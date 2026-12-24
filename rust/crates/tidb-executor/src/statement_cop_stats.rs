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

//! The statement's consumer of coprocessor response details: what Go's
//! `selectResult.fetchResp` feeds `StmtCtx.ExecDetails` for every response a
//! select reads (`MergeCopExecDetails`), which the statement summary later
//! reads back as `CopTasksSummary` and `ExecDetails`.

use std::collections::HashMap;
use std::time::Duration;

use tidb_distsql::select_response::CopResponseSink;
use tidb_distsql::SelectResultMetadata;
use tidb_kv::ResponseRuntimeStats;
use tidb_proto::ExecutorExecutionSummary;

use tidb_execdetails::exec_details::{
    CopTasksDetails, CopTasksSummary, ExecDetails, SyncExecDetails,
};

/// Go `StmtCtx.mu.execDetails` as a [`CopResponseSink`].
#[derive(Debug, Default)]
pub struct StatementCopStats {
    exec_details: SyncExecDetails,
    /// Go `ctx.Value(util.RUDetailsCtxKey)` of the statement whose responses
    /// these are, which TiFlash's reported RU is merged into.
    ru_details: Option<std::sync::Arc<tikv_client::RuDetails>>,
}

impl StatementCopStats {
    /// The statement's sink, merging TiFlash RU into `ru_details`.
    #[must_use]
    pub fn with_ru_details(ru_details: std::sync::Arc<tikv_client::RuDetails>) -> Self {
        Self {
            exec_details: SyncExecDetails::default(),
            ru_details: Some(ru_details),
        }
    }

    /// Starts the next statement's details in this statement's storage.
    pub fn reset(&mut self, ru_details: std::sync::Arc<tikv_client::RuDetails>) {
        self.exec_details.reset();
        self.ru_details = Some(ru_details);
    }

    /// Go `StatementContext.GetExecDetails`.
    #[must_use]
    pub fn exec_details(&self) -> ExecDetails {
        self.exec_details.exec_details()
    }

    /// Borrows `ExecDetails` under the lock without cloning its maps.
    pub fn with_exec_details<R>(&self, f: impl FnOnce(Option<&ExecDetails>) -> R) -> R {
        self.exec_details.with_exec_details(f)
    }

    /// Borrows `ExecDetails` and computes `CopTasksSummary` under a single lock
    /// without cloning `ExecDetails` or its backoff maps.
    pub fn with_exec_details_and_cop_summary<R>(
        &self,
        f: impl FnOnce(Option<&ExecDetails>, Option<CopTasksSummary>) -> R,
    ) -> R {
        self.exec_details.with_exec_details_and_cop_summary(f)
    }

    /// Go `StmtCtx.MergeExecDetails(nil, commitDetail)`, which `doCommit`
    /// runs after the commit.
    pub fn merge_commit_details(&self, commit_details: tidb_execdetails::exec_details::CommitDetails) {
        self.exec_details.merge_owned_commit_details(commit_details);
    }

    /// Go `StmtCtx.MergeLockKeysExecDetails` and
    /// `MergeSharedLockKeysExecDetails` of what the statement's locks spent.
    pub fn merge_lock_details(&self, details: tidb_kv::StatementLockDetails) {
        self.exec_details.merge_lock_keys_exec_details(details.exclusive);
        self.exec_details.merge_shared_lock_keys_exec_details(details.shared);
    }

    /// Go `StmtCtx.CopTasksDetails`: `None` when no cop task reported.
    #[must_use]
    pub fn cop_tasks_details(&self) -> Option<CopTasksDetails> {
        self.exec_details.cop_tasks_details()
    }

    /// Go `StmtCtx.CopTasksSummary`: `None` when no cop task reported.
    #[must_use]
    pub fn cop_tasks_summary(&self) -> Option<CopTasksSummary> {
        self.exec_details.cop_tasks_summary()
    }
}

impl CopResponseSink for StatementCopStats {
    fn record_cop_response(
        &self,
        _stream: u64,
        metadata: &SelectResultMetadata,
        sample: &ResponseRuntimeStats,
        fetch_duration: Duration,
        execution_summaries: &[ExecutorExecutionSummary],
    ) {
        // Go `selectResult.updateCopRuntimeStats`: a TiFlash response's
        // summaries carry TiFlash's RU, merged into the statement's
        // `RUDetails` (`MergeTiFlashRUConsumption`). This node keeps no
        // statement RU v2 metrics, Go's nil-metrics case, so the merge always
        // runs. A summary that fails to decode leaves the details unchanged;
        // the sink has no error path for Go's returned error.
        if metadata.store_type == tidb_kv::StoreType::TiFlash {
            if let Some(ru_details) = &self.ru_details {
                let _ = tidb_execdetails::tiflash_stats::merge_tiflash_ru_consumption(
                    execution_summaries,
                    ru_details,
                );
            }
        }
        self.exec_details.merge_cop_exec_details_borrowed(
            sample.scan_detail.as_ref(),
            &sample.time_detail,
            &sample.callee_address,
            sample.backoff_time,
            &sample.backoff_times,
            &sample.backoff_sleep_ns,
            fetch_duration,
        );
        self.exec_details
            .merge_read_pool_task_details(sample.read_pool_task_details.as_ref());
    }

    fn merge_read_pool_task_details(&self, details: Option<&tikv_client::util::PoolTaskDetails>) {
        self.exec_details.merge_read_pool_task_details(details);
    }
}

/// Go `selectResult.updateCopRuntimeStats` as a [`CopResponseSink`]: every
/// consumed response's execution summaries are recorded in the statement's
/// [`RuntimeStatsColl`](tidb_execdetails::runtime_stats::RuntimeStatsColl) under the
/// plan IDs the select result was built with (`copPlanIDs`), after the
/// statement's own exec-details consumer has seen the response.
pub struct RuntimeStatsCollSink {
    coll: std::sync::Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>,
    inner: Option<std::sync::Arc<dyn CopResponseSink>>,
    /// Go `selectResult.stats`, by select result: registered on its root
    /// plan when the select result closes.
    streams: tidb_goruntime::sync::Mutex<
        HashMap<u64, tidb_distsql::select_result_stats::SelectResultRuntimeStats>,
    >,
    /// Go `r.ctx.InRestrictedSQL`, which keeps internal reads out of the
    /// coprocessor-cache telemetry.
    in_restricted_sql: bool,
    /// Go `r.ctx.ResourceGroupName`.
    resource_group_name: std::sync::Arc<str>,
}

impl std::fmt::Debug for RuntimeStatsCollSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("RuntimeStatsCollSink").finish()
    }
}

impl RuntimeStatsCollSink {
    /// A sink recording into `coll` after `inner`.
    #[must_use]
    pub fn new(
        coll: std::sync::Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>,
        inner: Option<std::sync::Arc<dyn CopResponseSink>>,
    ) -> Self {
        Self {
            coll,
            inner,
            streams: tidb_goruntime::sync::Mutex::default(),
            in_restricted_sql: false,
            resource_group_name: tidb_sessionctx::default_resource_group_name(),
        }
    }

    /// The sink of a statement in the resource group `name`.
    #[must_use]
    pub fn with_resource_group_name(mut self, name: std::sync::Arc<str>) -> Self {
        self.resource_group_name = name;
        self
    }

    /// The sink of an internal (`InRestrictedSQL`) statement.
    #[must_use]
    pub fn with_in_restricted_sql(mut self, in_restricted_sql: bool) -> Self {
        self.in_restricted_sql = in_restricted_sql;
        self
    }
}

/// Go `selectResult.fetchRespWithIntermediateResults`' deferred
/// coprocessor-cache telemetry: the cumulative hit ratio after a response.
fn record_copr_cache_hit_telemetry(stats: &tidb_distsql::select_result_stats::SelectResultRuntimeStats) {
    use std::sync::atomic::Ordering::Relaxed;
    let ratio = stats.calc_cache_hit();
    if ratio >= 1.0 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE100_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.8 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE80_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.4 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE40_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.2 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE20_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.1 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE10_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.01 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE1_COUNT.fetch_add(1, Relaxed);
    }
    if ratio >= 0.0 {
        tidb_telemetry::CURRENT_COPR_CACHE_HIT_RATIO_GTE0_COUNT.fetch_add(1, Relaxed);
    }
}

impl CopResponseSink for RuntimeStatsCollSink {
    fn merge_read_pool_task_details(&self, details: Option<&tikv_client::util::PoolTaskDetails>) {
        if let Some(inner) = &self.inner {
            inner.merge_read_pool_task_details(details);
        }
    }

    fn record_cop_response(
        &self,
        stream: u64,
        metadata: &SelectResultMetadata,
        sample: &ResponseRuntimeStats,
        fetch_duration: Duration,
        execution_summaries: &[ExecutorExecutionSummary],
    ) {
        if let Some(inner) = &self.inner {
            inner.record_cop_response(
                stream,
                metadata,
                sample,
                fetch_duration,
                execution_summaries,
            );
        }
        // Go `updateCopRuntimeStats`' gate.
        if metadata.root_plan_id.is_none_or(|plan_id| plan_id <= 0)
            || (sample.callee_address.is_empty() && !sample.request_rpc_stats_present)
        {
            return;
        }
        if let Some(scan) = &sample.scan_detail {
            tikv_client::metrics::observe_read_sli(
                scan.processed_keys as u64,
                sample.time_detail.kv_read_wall_time.as_secs_f64(),
                scan.processed_keys_size as f64,
            );
        }
        // Go `getOrCreateRuntimeStats` and `mergeCopRuntimeStats`.
        {
            let mut streams = self
                .streams
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let stats = streams.entry(stream).or_insert_with(|| {
                tidb_distsql::select_result_stats::SelectResultRuntimeStats::with_concurrency(
                    i64::try_from(metadata.dist_sql_concurrency).unwrap_or(i64::MAX),
                )
            });
            stats.merge_cop_runtime_stats_borrowed(
                sample
                    .scan_detail
                    .as_ref()
                    .map_or(0, |scan| scan.processed_keys),
                &sample.backoff_sleep_ns,
                sample.time_detail.process_time,
                sample.time_detail.wait_time,
                sample.req_stats.as_ref().map(|stats| stats.0.as_ref()),
                sample.copr_cache_hit,
                sample.resp_time,
            );
            // Ignore internal sql.
            if !self.in_restricted_sql && stats.cop_resp_count() > 0 {
                record_copr_cache_hit_telemetry(stats);
            }
        }
        let store_type = metadata.store_type.runtime_store_type();
        let plan_ids = &metadata.cop_plan_ids;
        let valid = |summary: &ExecutorExecutionSummary| {
            summary.time_processed_ns.is_some()
                && summary.num_produced_rows.is_some()
                && summary.num_iterations.is_some()
        };
        // If has_executor is true, the summary is returned from TiFlash.
        let has_executor = execution_summaries
            .iter()
            .find(|summary| valid(summary))
            .is_some_and(|summary| summary.executor_id.is_some());
        if metadata.store_type == tidb_kv::StoreType::TiKv && !has_executor {
            if !self.coll.record_tikv_cop_response(
                plan_ids,
                store_type,
                sample.scan_detail.as_ref(),
                &sample.time_detail,
                sample.read_pool_task_details.as_ref(),
                execution_summaries,
            ) {
                tidb_log::warn(
                    "invalid cop task execution summaries",
                    &[
                        tidb_log::Field::new("expected", tidb_log::Value::I64(plan_ids.len() as i64)),
                        tidb_log::Field::new("received", tidb_log::Value::I64(execution_summaries.len() as i64)),
                    ],
                );
            }
            return;
        }
        let record_root = |summary| {
            if let Some(&root_plan_id) = plan_ids.last().filter(|plan_id| **plan_id > 0) {
                self.coll.record_cop_stats(
                    root_plan_id as i64,
                    store_type,
                    sample.scan_detail.as_ref(),
                    sample.time_detail,
                    sample.read_pool_task_details.as_ref(),
                    summary,
                );
            }
        };
        if metadata.store_type == tidb_kv::StoreType::TiKv {
            let cop_plan_ids: Vec<i64> = plan_ids.iter().map(|&plan_id| plan_id as i64).collect();
            self.coll.record_expected_cop_response_summaries(&cop_plan_ids);
            if execution_summaries.is_empty() {
                record_root(None);
                return;
            }
            if execution_summaries.len() != plan_ids.len() || !execution_summaries.iter().all(valid) {
                self.coll.invalidate_cop_response_summaries(&cop_plan_ids);
                tidb_log::warn(
                    "invalid cop task execution summaries",
                    &[
                        tidb_log::Field::new("expected", tidb_log::Value::I64(plan_ids.len() as i64)),
                        tidb_log::Field::new("received", tidb_log::Value::I64(execution_summaries.len() as i64)),
                    ],
                );
                return;
            }
        } else if !has_executor && execution_summaries.len() != plan_ids.len() {
            // TiFlash streaming responses carry positional execution
            // summaries only in the last response.
            return;
        }
        if has_executor {
            record_root(None);
            tidb_distsql::select_result_stats::record_execution_summaries_for_tiflash_tasks(
                &*self.coll,
                execution_summaries,
                store_type,
                plan_ids,
            );
            // Report MPP cross AZ network traffic bytes to the resource
            // control manager.
            let inter_zone_bytes = self.coll.get_stmt_cop_runtime_stats().tiflash_network_stats.map_or(0, |stats| {
                stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_inter_zone_traffic_bytes()
            });
            if inter_zone_bytes > 0 {
                crate::table_reader::report_ru_consumption(
                    &self.resource_group_name,
                    &tidb_proto::resource_manager::Consumption {
                        read_cross_az_traffic_bytes: inter_zone_bytes,
                        ..Default::default()
                    },
                );
            }
            return;
        }
        for (index, (summary, plan_id)) in execution_summaries.iter().zip(plan_ids.iter()).enumerate() {
            let summary = valid(summary).then_some(summary);
            if index + 1 == plan_ids.len() {
                record_root(summary);
            } else if let Some(summary) = summary.filter(|_| *plan_id > 0) {
                self.coll
                    .record_one_cop_task(*plan_id as i64, store_type, summary);
            }
        }
    }

    /// Go `selectResult.closeImpl`'s registration of `r.stats` on the root
    /// plan.
    fn close_select_result(
        &self,
        stream: u64,
        metadata: &SelectResultMetadata,
        close: &tidb_distsql::select_response::SelectResultClose,
    ) {
        let stats = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&stream);
        let (Some(mut stats), Some(root_plan_id)) = (stats, metadata.root_plan_id) else {
            return;
        };
        if root_plan_id <= 0 {
            return;
        }
        stats.limiter_wait.merge(close.limiter_wait);
        if let Some(info) = close.cop_info {
            stats.dist_sql_concurrency = i64::try_from(info.concurrency).unwrap_or(i64::MAX);
            stats.extra_concurrency = i64::try_from(info.extra_concurrency).unwrap_or(i64::MAX);
            stats.build_task_duration = info.build_task_elapsed;
            // Go `selectResult.Close`: `if batched != 0 || fallback != 0`.
            if info.store_batched_num != 0 || info.store_batched_fallback_num != 0 {
                stats.store_batched_num = info.store_batched_num;
                stats.store_batched_fallback_num = info.store_batched_fallback_num;
            }
        }
        stats.fetch_rsp_duration = close.fetch_duration;
        self.coll.register_stats(root_plan_id as i64, Box::new(stats));
    }
}

#[cfg(test)]
mod runtime_stats_coll_sink_tests {
    use super::*;
    use std::sync::Arc;
    use tidb_distsql::select_with_runtime_stats;
    use tidb_distsql::SelectInput;
    use tidb_kv::StoreType;

    fn metadata(cop_plan_ids: Vec<isize>, root: isize) -> SelectResultMetadata {
        select_with_runtime_stats(
            SelectInput {
                store_type: StoreType::TiKv,
                ..SelectInput::default()
            },
            cop_plan_ids,
            root,
        )
    }

    fn summary(rows: u64, iterations: u64) -> ExecutorExecutionSummary {
        ExecutorExecutionSummary {
            time_processed_ns: Some(1_000),
            num_produced_rows: Some(rows),
            num_iterations: Some(iterations),
            ..ExecutorExecutionSummary::default()
        }
    }

    fn sample() -> ResponseRuntimeStats {
        ResponseRuntimeStats {
            callee_address: "127.0.0.1:20160".to_owned(),
            scan_detail: Some(tikv_client::util::ScanDetail {
                processed_keys: 12,
                processed_keys_size: 555,
                total_keys: 13,
                rocksdb_delete_skipped_count: 12,
                rocksdb_key_skipped_count: 24,
                ..tikv_client::util::ScanDetail::default()
            }),
            ..ResponseRuntimeStats::default()
        }
    }

    /// Go `selectResult.updateCopRuntimeStats` for a `Selection(TableScan)`
    /// reader: the scan (`copPlanIDs[0]`) reports only its summary, the root
    /// cop executor (`copPlanIDs[last]`) also the response's scan and time
    /// details (Go's `EXPLAIN ANALYZE` of `select * from t where b = 3`).
    #[test]
    fn positional_summaries_record_scan_detail_on_the_root_cop_executor() {
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let sink = RuntimeStatsCollSink::new(Arc::clone(&coll), None);
        sink.record_cop_response(
            1,
            &metadata(vec![5, 6], 7),
            &sample(),
            Duration::ZERO,
            &[summary(12, 1), summary(1, 1)],
        );
        let scan = coll.get_cop_stats(5).unwrap();
        assert_eq!(scan.lock().unwrap().get_act_rows(), 12);
        assert_eq!(scan.lock().unwrap().string(), "tikv_task:{time:1µs, loops:1}");
        let selection = coll.get_cop_stats(6).unwrap();
        assert_eq!(selection.lock().unwrap().get_act_rows(), 1);
        assert_eq!(
            selection.lock().unwrap().string(),
            "tikv_task:{time:1µs, loops:1}, scan_detail: {total_process_keys: 12, \
             total_process_keys_size: 555, total_keys: 13, rocksdb: {delete_skipped_count: 12, \
             key_skipped_count: 24, block: {}}}"
        );
        assert!(coll.get_cop_stats(7).is_none());
    }

    /// Go `updateCopRuntimeStats`: TiFlash's cross-zone traffic is charged to
    /// the statement's resource group, and each response's read reaches the
    /// read SLI metrics.
    #[test]
    fn cross_zone_traffic_and_read_sli_are_reported() {
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&reported);
        crate::table_reader::bind_ru_consumption_reporter(Some(Arc::new(move |name: &str, consumption: &_| {
            let consumption: &tidb_proto::resource_manager::Consumption = consumption;
            if name == "cross-zone" {
                seen.lock().unwrap().push(consumption.read_cross_az_traffic_bytes);
            }
        })));
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let sink = RuntimeStatsCollSink::new(coll, None).with_resource_group_name("cross-zone".into());
        let metadata = select_with_runtime_stats(
            SelectInput { store_type: StoreType::TiFlash, ..SelectInput::default() },
            vec![5],
            7,
        );
        let from_tiflash = |inter_zone| ExecutorExecutionSummary {
            executor_id: Some("ExchangeSender_5".into()),
            tiflash_network_summary: Some(tidb_proto::tipb::TiFlashNetWorkSummary {
                inner_zone_send_bytes: Some(1),
                inner_zone_receive_bytes: Some(1),
                inter_zone_send_bytes: Some(inter_zone),
                inter_zone_receive_bytes: Some(9),
            }),
            ..summary(1, 1)
        };
        sink.record_cop_response(1, &metadata, &sample(), Duration::ZERO, &[from_tiflash(0)]);
        assert!(reported.lock().unwrap().is_empty());
        sink.record_cop_response(1, &metadata, &sample(), Duration::ZERO, &[from_tiflash(300)]);
        crate::table_reader::bind_ru_consumption_reporter(None);
        assert_eq!(*reported.lock().unwrap(), [300]);

        let small_reads =
            || tikv_client::metrics::global_metrics().histogram("TiKVSmallReadDuration").unwrap().get_sample_count();
        let before = small_reads();
        let mut read = sample();
        read.time_detail.kv_read_wall_time = Duration::from_millis(3);
        sink.record_cop_response(1, &metadata, &read, Duration::ZERO, &[]);
        assert!(small_reads() > before);
    }

    /// Go's `malformed` arm: a summary slice that does not line up with
    /// `copPlanIDs` records nothing, and a response without summaries still
    /// records its request-root scan evidence.
    #[test]
    fn malformed_summaries_record_nothing_and_missing_ones_keep_root_evidence() {
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let sink = RuntimeStatsCollSink::new(Arc::clone(&coll), None);
        sink.record_cop_response(
            1,
            &metadata(vec![5, 6], 7),
            &sample(),
            Duration::ZERO,
            &[summary(12, 1)],
        );
        assert!(coll.get_cop_stats(5).is_none());
        assert!(coll.get_cop_stats(6).is_none());
        sink.record_cop_response(1, &metadata(vec![5, 6], 7), &sample(), Duration::ZERO, &[]);
        assert!(coll.get_cop_stats(5).is_none());
        let root = coll.get_cop_stats(6).unwrap();
        assert!(root
            .lock()
            .unwrap()
            .string()
            .starts_with(", scan_detail: {total_process_keys: 12"));
        // Go's first gate: no root plan, nothing recorded.
        sink.record_cop_response(
            1,
            &metadata(vec![8], 0),
            &sample(),
            Duration::ZERO,
            &[summary(1, 1)],
        );
        assert!(coll.get_cop_stats(8).is_none());
    }

    /// Go `TestUpdateCopRuntimeStats`' summary evidence: every consumed TiKV
    /// response expects one summary per cop plan, recorded before the
    /// summaries are validated; a response with none leaves the plan
    /// incomplete while earlier rows stay usable, and a truncated vector
    /// poisons every plan slot.
    #[test]
    fn cop_responses_record_checked_summary_evidence() {
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let sink = RuntimeStatsCollSink::new(Arc::clone(&coll), None);
        let one_plan = metadata(vec![1234], 1234);
        let with_size = |processed_keys_size| ResponseRuntimeStats {
            callee_address: "callee".to_owned(),
            scan_detail: Some(tikv_client::util::ScanDetail {
                processed_keys_size,
                ..tikv_client::util::ScanDetail::default()
            }),
            ..ResponseRuntimeStats::default()
        };
        sink.record_cop_response(1, &one_plan, &with_size(0), Duration::ZERO, &[summary(1, 1)]);
        let snapshot = coll.get_cop_rows_snapshot(1234);
        assert!(snapshot.complete());
        assert_eq!(snapshot.rows, 1);

        // multiple responses
        sink.record_cop_response(1, &one_plan, &with_size(2), Duration::ZERO, &[summary(2, 1)]);
        let snapshot = coll.get_cop_rows_snapshot(1234);
        assert!(snapshot.complete());
        assert_eq!(snapshot.rows, 3);
        assert_eq!(snapshot.observed_summaries, 2);

        // A consumed response with no summary stays marked incomplete while
        // rows from the two valid responses stay usable.
        sink.record_cop_response(1, &one_plan, &with_size(3), Duration::ZERO, &[]);
        let snapshot = coll.get_cop_rows_snapshot(1234);
        assert!(!snapshot.complete());
        assert!(snapshot.observed());
        assert_eq!(snapshot.rows, 3);
        assert_eq!(snapshot.observed_summaries, 2);
        assert_eq!(snapshot.expected_summaries, 3);
        assert_eq!(coll.get_cop_scan_detail(1234).unwrap().processed_keys_size, 5);

        // A non-empty, truncated vector is contradictory rather than a
        // missing response: it poisons every plan slot even after an earlier
        // valid response.
        let two_plans = metadata(vec![1234, 1235], 1234);
        sink.record_cop_response(2, &two_plans, &with_size(0), Duration::ZERO, &[summary(1, 1), summary(2, 1)]);
        sink.record_cop_response(2, &two_plans, &with_size(0), Duration::ZERO, &[summary(1, 1)]);
        for plan_id in [1234, 1235] {
            let snapshot = coll.get_cop_rows_snapshot(plan_id);
            assert!(snapshot.invalid, "{plan_id}");
            assert!(!snapshot.observed(), "{plan_id}");
        }
    }

    /// Go `selectResult.closeImpl`: the select result's stats are registered
    /// on its root plan when it closes, with the concurrency and task-build
    /// time the iterator reports, and render before the cop stats.
    #[test]
    fn close_registers_the_select_result_stats_on_the_root_plan() {
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let sink = RuntimeStatsCollSink::new(Arc::clone(&coll), None);
        let metadata = metadata(vec![5], 7);
        let mut one = sample();
        one.resp_time = Duration::from_micros(749);
        sink.record_cop_response(3, &metadata, &one, Duration::ZERO, &[summary(12, 1)]);
        assert_eq!(coll.root_group_runtime_info(7), None);
        sink.close_select_result(
            3,
            &metadata,
            &tidb_distsql::select_response::SelectResultClose {
                fetch_duration: Duration::from_micros(756),
                cop_info: Some(tidb_kv::CopInfo {
                    concurrency: 1,
                    extra_concurrency: 0,
                    build_task_elapsed: Duration::from_nanos(3_540),
                    ..tidb_kv::CopInfo::default()
                }),
                ..tidb_distsql::select_response::SelectResultClose::default()
            },
        );
        let text = coll.root_group_runtime_info(7).unwrap();
        assert!(
            text.starts_with("cop_task: {num: 1, max: 749µs, proc_keys: 12, "),
            "{text}"
        );
        assert!(
            text.ends_with(
                ", build_task_duration: 3.54µs, max_distsql_concurrency: 1}, \
                 fetch_resp_duration: 756µs"
            ),
            "{text}"
        );
        // A second close registers nothing more.
        sink.close_select_result(3, &metadata, &tidb_distsql::select_response::SelectResultClose::default());
        assert_eq!(coll.root_group_runtime_info(7).unwrap(), text);
    }
}

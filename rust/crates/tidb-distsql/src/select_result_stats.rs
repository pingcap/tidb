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

//! Go `pkg/distsql/select_result.go`'s `selectResultRuntimeStats`: what a
//! select result registers on its root plan when it closes, rendered as
//! `cop_task: {...}, fetch_resp_duration: ..., rpc_info:{...}`.

use std::any::Any;
use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use std::sync::Arc;

use tidb_kv::{LimiterWaitStats, ResponseRuntimeStats};
use tidb_proto::ExecutorExecutionSummary;

use tidb_execdetails::runtime_stats::{
    format_duration, CanGetFloat64, Duration, Int64, Percentile, RuntimeStats,
    TP_SELECT_RESULT_RUNTIME_STATS,
};

/// Go `selectResultRuntimeStats`.
#[derive(Clone, Default)]
pub struct SelectResultRuntimeStats {
    cop_resp_time: Percentile<Duration>,
    proc_keys: Percentile<Int64>,
    backoff_sleep: BTreeMap<String, StdDuration>,
    total_process_time: StdDuration,
    total_wait_time: StdDuration,
    req_stat: Option<tikv_client::RegionRequestRuntimeStats>,
    /// Go `distSQLConcurrency`.
    pub dist_sql_concurrency: i64,
    /// Go `extraConcurrency`.
    pub extra_concurrency: i64,
    copr_cache_hit_num: i64,
    /// Go `storeBatchedNum`.
    pub store_batched_num: u64,
    /// Go `storeBatchedFallbackNum`.
    pub store_batched_fallback_num: u64,
    /// Go `buildTaskDuration`.
    pub build_task_duration: StdDuration,
    /// Go `fetchRspDuration`.
    pub fetch_rsp_duration: StdDuration,
    /// Go `limiterWait`.
    pub limiter_wait: LimiterWaitStats,
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "Go time.Duration(float64) conversion"
)]
fn float_duration(nanos: f64) -> String {
    format_duration(StdDuration::from_nanos((nanos as i64).max(0) as u64))
}

impl SelectResultRuntimeStats {
    /// Go `selectResultRuntimeStats.mergeCopRuntimeStats` of a response that
    /// took `RespTime` to come.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "Go int64(time.Duration) conversion"
    )]
    pub fn merge_cop_runtime_stats(&mut self, cop_stats: &ResponseRuntimeStats) {
        self.cop_resp_time.add(Duration(cop_stats.resp_time.as_nanos() as i64));
        self.proc_keys.add(Int64(cop_stats.scan_detail.as_ref().map_or(0, |scan| scan.processed_keys)));
        for (kind, nanos) in &cop_stats.backoff_sleep_ns {
            *self.backoff_sleep.entry(kind.clone()).or_default() += StdDuration::from_nanos(*nanos);
        }
        self.total_process_time += cop_stats.time_detail.process_time;
        self.total_wait_time += cop_stats.time_detail.wait_time;
        if let Some(req_stats) = &cop_stats.req_stats {
            match &self.req_stat {
                None => self.req_stat = Some(tikv_client::RegionRequestRuntimeStats::clone(&req_stats.0)),
                Some(existing) => existing.merge(&req_stats.0),
            }
        }
        if cop_stats.copr_cache_hit {
            self.copr_cache_hit_num += 1;
        }
    }

    /// Go `selectResult.getOrCreateRuntimeStats`.
    pub(crate) fn get_or_create_runtime_stats<'a>(
        stats: &'a mut Option<Box<Self>>,
        metadata: &crate::SelectResultMetadata,
        cop_info: CopInfoOf<'_>,
    ) -> &'a mut Self {
        stats.get_or_insert_with(|| {
            let mut stats = Self {
                dist_sql_concurrency: i64::try_from(metadata.dist_sql_concurrency).unwrap_or(i64::MAX),
                ..Self::default()
            };
            if let Some(info) = cop_info() {
                stats.dist_sql_concurrency = i64::try_from(info.concurrency).unwrap_or(i64::MAX);
                stats.extra_concurrency = i64::try_from(info.extra_concurrency).unwrap_or(i64::MAX);
            }
            Box::new(stats)
        })
    }

    /// Go `backoffSleep`.
    #[must_use]
    pub const fn backoff_sleep(&self) -> &BTreeMap<String, StdDuration> {
        &self.backoff_sleep
    }

    /// Go `r.stats.copRespTime.Size()`: the responses recorded so far.
    #[must_use]
    pub fn cop_resp_count(&self) -> usize {
        self.cop_resp_time.size()
    }

    /// Go `selectResultRuntimeStats.calcCacheHit`.
    #[expect(clippy::cast_precision_loss, reason = "Go float64(int64) division")]
    #[must_use]
    pub fn calc_cache_hit(&self) -> f64 {
        let hit = self.copr_cache_hit_num;
        let mut total = self.cop_resp_time.size();
        if self.store_batched_num > 0 {
            total += self.store_batched_num as usize;
        }
        if total == 0 {
            return 0.0;
        }
        hit as f64 / total as f64
    }
}

impl RuntimeStats for SelectResultRuntimeStats {
    /// Go `selectResultRuntimeStats.String`.
    fn string(&self) -> String {
        let mut buf = String::new();
        let mut cop_resp_time = self.cop_resp_time.clone();
        let mut proc_keys = self.proc_keys.clone();
        let size = cop_resp_time.size();
        if size > 0 {
            if size == 1 {
                buf.push_str(&format!(
                    "cop_task: {{num: 1, max: {}, proc_keys: {}",
                    float_duration(cop_resp_time.get_percentile(0.0)),
                    tidb_go_strconv::format_float(proc_keys.get_percentile(0.0), b'g', -1, 64),
                ));
            } else {
                let v_max = cop_resp_time.get_max();
                let v_min = cop_resp_time.get_min();
                let v_p95 = cop_resp_time.get_percentile(0.95);
                let sum = cop_resp_time.sum();
                let key_max = proc_keys.get_max();
                let key_p95 = proc_keys.get_percentile(0.95);
                buf.push_str(&format!(
                    "cop_task: {{num: {size}, max: {}, min: {}, avg: {}, p95: {}",
                    float_duration(v_max.get_float64()),
                    float_duration(v_min.get_float64()),
                    float_duration(sum / size as f64),
                    float_duration(v_p95),
                ));
                if key_max.0 > 0 {
                    buf.push_str(&format!(
                        ", max_proc_keys: {}, p95_proc_keys: {}",
                        key_max.0, key_p95 as i64
                    ));
                }
            }
            if !self.total_process_time.is_zero() {
                buf.push_str(", tot_proc: ");
                buf.push_str(&format_duration(self.total_process_time));
                if !self.total_wait_time.is_zero() {
                    buf.push_str(", tot_wait: ");
                    buf.push_str(&format_duration(self.total_wait_time));
                }
            }
            if tidb_config::tikvcfg::get_global_config()
                .tikv_client
                .copr_cache
                .capacity_mb
                > 0.0
            {
                buf.push_str(&format!(
                    ", copr_cache_hit_ratio: {:.2}",
                    self.calc_cache_hit()
                ));
            } else {
                buf.push_str(", copr_cache: disabled");
            }
            if !self.build_task_duration.is_zero() {
                buf.push_str(", build_task_duration: ");
                buf.push_str(&format_duration(self.build_task_duration));
            }
            if self.limiter_wait.total_ns != 0 {
                buf.push_str(", limiter_wait:{total:");
                buf.push_str(&format_duration(StdDuration::from_nanos(
                    self.limiter_wait.total_ns,
                )));
                buf.push_str(", max:");
                buf.push_str(&format_duration(StdDuration::from_nanos(
                    self.limiter_wait.max_ns,
                )));
                buf.push('}');
            }
            if self.dist_sql_concurrency > 0 {
                buf.push_str(&format!(
                    ", max_distsql_concurrency: {}",
                    self.dist_sql_concurrency
                ));
            }
            if self.extra_concurrency > 0 {
                buf.push_str(&format!(
                    ", max_extra_concurrency: {}",
                    self.extra_concurrency
                ));
            }
            if self.store_batched_num > 0 {
                buf.push_str(&format!(", store_batch_num: {}", self.store_batched_num));
            }
            if self.store_batched_fallback_num > 0 {
                buf.push_str(&format!(
                    ", store_batch_fallback_num: {}",
                    self.store_batched_fallback_num
                ));
            }
            buf.push('}');
            if !self.fetch_rsp_duration.is_zero() {
                buf.push_str(", fetch_resp_duration: ");
                buf.push_str(&format_duration(self.fetch_rsp_duration));
            }
        }
        let rpc_stats = self
            .req_stat
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        if !rpc_stats.is_empty() {
            buf.push_str(", rpc_info:{");
            buf.push_str(&rpc_stats);
            buf.push('}');
        }
        if !self.backoff_sleep.is_empty() {
            buf.push_str(", backoff{");
            for (index, (kind, sleep)) in self.backoff_sleep.iter().enumerate() {
                if index > 0 {
                    buf.push_str(", ");
                }
                buf.push_str(&format!("{kind}: {}", format_duration(*sleep)));
            }
            buf.push('}');
        }
        buf
    }

    /// Go `selectResultRuntimeStats.Merge`.
    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(other) = other.as_any().downcast_ref::<SelectResultRuntimeStats>() else {
            return;
        };
        self.cop_resp_time.merge_percentile(&other.cop_resp_time);
        self.proc_keys.merge_percentile(&other.proc_keys);
        for (kind, sleep) in &other.backoff_sleep {
            *self.backoff_sleep.entry(kind.clone()).or_default() += *sleep;
        }
        self.total_process_time += other.total_process_time;
        self.total_wait_time += other.total_wait_time;
        if let Some(other_req) = &other.req_stat {
            match &self.req_stat {
                None => self.req_stat = Some(other_req.clone()),
                Some(existing) => existing.merge(other_req),
            }
        }
        self.copr_cache_hit_num += other.copr_cache_hit_num;
        self.dist_sql_concurrency = self.dist_sql_concurrency.max(other.dist_sql_concurrency);
        self.extra_concurrency = self.extra_concurrency.max(other.extra_concurrency);
        self.store_batched_num += other.store_batched_num;
        self.store_batched_fallback_num += other.store_batched_fallback_num;
        self.build_task_duration += other.build_task_duration;
        self.fetch_rsp_duration += other.fetch_rsp_duration;
        self.limiter_wait.merge(other.limiter_wait);
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.clone())
    }

    fn tp(&self) -> i32 {
        TP_SELECT_RESULT_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(keys: i64, process_us: u64, wait_us: u64, resp_ns: u64) -> ResponseRuntimeStats {
        let req_stats = tikv_client::RegionRequestRuntimeStats::new();
        req_stats.record_rpc(
            tikv_client::CommandType::Coprocessor,
            StdDuration::from_micros(700),
        );
        ResponseRuntimeStats {
            scan_detail: Some(tikv_client::util::ScanDetail { processed_keys: keys, ..Default::default() }),
            time_detail: tikv_client::util::TimeDetail {
                process_time: StdDuration::from_micros(process_us),
                wait_time: StdDuration::from_micros(wait_us),
                ..Default::default()
            },
            req_stats: Some(tidb_kv::RequestStatsSample(Arc::new(req_stats))),
            resp_time: StdDuration::from_nanos(resp_ns),
            ..ResponseRuntimeStats::default()
        }
    }

    /// Go's `EXPLAIN ANALYZE` of a one-task table reader:
    /// `cop_task: {num: 1, max: 749.1µs, proc_keys: 12, tot_proc: 41.3µs,
    /// tot_wait: 69µs, copr_cache_hit_ratio: 0.00, build_task_duration:
    /// 3.54µs, max_distsql_concurrency: 1}, fetch_resp_duration: 756.1µs,
    /// rpc_info:{Cop:{num_rpc:1, total_time:741.6µs}}`.
    #[test]
    fn one_task_matches_gos_string() {
        let mut stats = SelectResultRuntimeStats {
            dist_sql_concurrency: 1,
            build_task_duration: StdDuration::from_nanos(3_540),
            fetch_rsp_duration: StdDuration::from_nanos(756_100),
            ..SelectResultRuntimeStats::default()
        };
        let mut one = sample(12, 41, 69, 749_100);
        one.time_detail.process_time = StdDuration::from_nanos(41_300);
        stats.merge_cop_runtime_stats(&one);
        let text = stats.string();
        let expected_head =
            "cop_task: {num: 1, max: 749.1µs, proc_keys: 12, tot_proc: 41.3µs, tot_wait: 69µs, ";
        assert!(text.starts_with(expected_head), "{text}");
        assert!(
            text.ends_with(
                ", build_task_duration: 3.54µs, max_distsql_concurrency: 1}, \
                 fetch_resp_duration: 756.1µs, rpc_info:{Cop:{num_rpc:1, total_time:700µs}}"
            ),
            "{text}"
        );
        assert!(
            text.contains("copr_cache_hit_ratio: 0.00") || text.contains("copr_cache: disabled"),
            "{text}"
        );
    }

    /// Go prints the one task's `proc_keys` with `%v` of a float64: a million
    /// is `1e+06`.
    #[test]
    fn a_million_processed_keys_print_as_gos_float() {
        for (keys, want) in [
            (999_999, "proc_keys: 999999,"),
            (1_000_000, "proc_keys: 1e+06,"),
            (1_234_567, "proc_keys: 1.234567e+06,"),
        ] {
            let mut stats = SelectResultRuntimeStats::default();
            stats.merge_cop_runtime_stats(&sample(keys, 41, 69, 749_100));
            let text = stats.string();
            assert!(text.contains(want), "{text}");
        }
    }

    /// Go's two-task form carries min/avg/p95 and the processed-key maxima
    /// (`IndexMerge`'s probe: `cop_task: {num: 2, max: 1.43ms, min: 542.8µs,
    /// avg: 987.1µs, p95: 1.43ms, max_proc_keys: 2, p95_proc_keys: 2, ...`).
    #[test]
    fn two_tasks_print_min_avg_p95_and_key_maxima() {
        let mut stats = SelectResultRuntimeStats::default();
        stats.merge_cop_runtime_stats(&sample(1, 30, 0, 1_430_000));
        stats.merge_cop_runtime_stats(&sample(2, 45, 0, 542_800));
        let text = stats.string();
        assert!(
            text.starts_with(
                "cop_task: {num: 2, max: 1.43ms, min: 542.8µs, avg: 986.4µs, p95: 1.43ms, \
                 max_proc_keys: 2, p95_proc_keys: 2, tot_proc: 75µs"
            ),
            "{text}"
        );
        assert!(
            text.ends_with("rpc_info:{Cop:{num_rpc:2, total_time:1.4ms}}"),
            "{text}"
        );
    }

    /// Go `Merge` adds counts and keeps the larger concurrency.
    #[test]
    fn merge_adds_samples_and_keeps_max_concurrency() {
        let mut left = SelectResultRuntimeStats {
            dist_sql_concurrency: 1,
            ..SelectResultRuntimeStats::default()
        };
        left.merge_cop_runtime_stats(&sample(1, 1, 0, 10_000));
        let mut right = SelectResultRuntimeStats {
            dist_sql_concurrency: 4,
            extra_concurrency: 2,
            ..SelectResultRuntimeStats::default()
        };
        right.merge_cop_runtime_stats(&sample(3, 1, 0, 20_000));
        left.merge(&right);
        let text = left.string();
        assert!(text.contains("cop_task: {num: 2, max: 20µs"), "{text}");
        assert!(
            text.contains("max_distsql_concurrency: 4, max_extra_concurrency: 2}"),
            "{text}"
        );
    }
}

/// The two operations a DistSQL request needs from its domain's controller.
/// A resource group name is only unique within that domain.
pub trait ResourceGroupController: Send + Sync {
    fn has_limited_burst(&self, name: &str) -> Option<bool>;
    fn report_consumption(&self, name: &str, consumption: &tidb_proto::resource_manager::Consumption);
}

impl ResourceGroupController for tikv_client::pd_resource_group::controller::ResourceGroupsController {
    fn has_limited_burst(&self, name: &str) -> Option<bool> {
        self.get_resource_group_runtime_state(name).map(|state| state.has_limited_burst)
    }

    fn report_consumption(&self, name: &str, consumption: &tidb_proto::resource_manager::Consumption) {
        self.report_consumption(name, consumption);
    }
}

/// The statistics fields of Go's `DistSQLContext` (`selectResult.ctx`): where
/// a statement's select results record the coprocessor responses they read.
/// A statement has one only while it collects execution info.
#[derive(Clone)]
pub struct DistSqlStats {
    /// Go `ExecDetails`, `None` where no statement keeps any.
    pub exec_details: Option<Arc<tidb_execdetails::exec_details::SyncExecDetails>>,
    /// Go `RuntimeStatsColl`.
    pub runtime_stats_coll: Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>,
    /// Go `CPUUsage`.
    pub cpu_usage: Option<Arc<tidb_ppcpuusage::SqlCpuUsages>>,
    /// Go `ctx.Value(util.RUDetailsCtxKey)`.
    pub ru_details: Option<Arc<tikv_client::RuDetails>>,
    /// Go `execdetails.RUV2MetricsFromContext(ctx)`.
    pub ruv2_metrics: Option<Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>>,
    /// Go `ResourceGroupName`.
    pub resource_group_name: Arc<str>,
    /// Go `RUConsumptionReporter.ReportConsumption`.
    pub resource_controller: Option<Arc<dyn ResourceGroupController>>,
    /// Go `InRestrictedSQL`.
    pub in_restricted_sql: bool,
}

impl std::fmt::Debug for DistSqlStats {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("DistSqlStats").finish_non_exhaustive()
    }
}

/// Go `copr.CopInfo` of the response a select result reads, for the stats it
/// creates on its first response.
type CopInfoOf<'a> = &'a dyn Fn() -> Option<tidb_kv::CopInfo>;

impl DistSqlStats {
    /// Statistics recorded into `runtime_stats_coll` alone.
    #[must_use]
    pub fn new(runtime_stats_coll: Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>) -> Self {
        Self {
            exec_details: None,
            runtime_stats_coll,
            cpu_usage: None,
            ru_details: None,
            ruv2_metrics: None,
            resource_group_name: Arc::from("default"),
            resource_controller: None,
            in_restricted_sql: false,
        }
    }

    /// Go `r.ctx.ExecDetails.MergeCopExecDetails(&copStats.CopExecDetails, duration)`.
    pub(crate) fn merge_cop_exec_details(&self, cop_stats: &ResponseRuntimeStats, duration: StdDuration) {
        if let Some(exec_details) = &self.exec_details {
            exec_details.merge_cop_exec_details(
                cop_stats.scan_detail.as_ref(),
                &cop_stats.time_detail,
                &cop_stats.callee_address,
                cop_stats.backoff_time,
                &cop_stats.backoff_times,
                &cop_stats.backoff_sleep_ns,
                duration,
            );
        }
    }

    /// Go `r.ctx.ExecDetails.MergeReadPoolTaskDetails`, also a point read's
    /// (`PointGetExecutor.Close` / `BatchPointGetExec.Close`).
    pub fn merge_read_pool_task_details(&self, details: Option<&tikv_client::util::PoolTaskDetails>) {
        if let Some(exec_details) = &self.exec_details {
            exec_details.merge_read_pool_task_details(details);
        }
    }

    /// Go `selectResult.updateCopRuntimeStats`: one response's statistics,
    /// with the execution summaries it carried; `None` is Go's
    /// `forUnconsumedStats`, for statistics that came with no response to
    /// decode.
    pub(crate) fn update_cop_runtime_stats(
        &self,
        metadata: &crate::SelectResultMetadata,
        stats: &mut Option<Box<SelectResultRuntimeStats>>,
        cop_info: CopInfoOf<'_>,
        cop_stats: &ResponseRuntimeStats,
        execution_summaries: Option<&[ExecutorExecutionSummary]>,
    ) -> Result<(), String> {
        if metadata.root_plan_id.is_none_or(|plan_id| plan_id <= 0)
            || (cop_stats.callee_address.is_empty() && !cop_stats.request_rpc_stats_present)
        {
            return Ok(());
        }
        let scan = cop_stats.scan_detail.as_ref();
        let read_time = cop_stats.time_detail.kv_read_wall_time;
        if scan.is_some_and(|scan| scan.processed_keys > 0) || !read_time.is_zero() {
            let (read_keys, read_size) =
                scan.map_or((0, 0), |scan| (scan.processed_keys, scan.processed_keys_size));
            tikv_client::metrics::observe_read_sli(read_keys as u64, read_time.as_secs_f64(), read_size as f64);
        }
        SelectResultRuntimeStats::get_or_create_runtime_stats(stats, metadata, cop_info).merge_cop_runtime_stats(cop_stats);

        let coll = &self.runtime_stats_coll;
        let store_type = metadata.store_type;
        let plan_ids = &metadata.cop_plan_ids;
        let record_root = |summary: Option<&ExecutorExecutionSummary>| {
            if let Some(&plan_id) = plan_ids.last().filter(|plan_id| **plan_id > 0) {
                coll.record_cop_stats(
                    plan_id as i64,
                    store_type,
                    scan,
                    cop_stats.time_detail,
                    cop_stats.read_pool_task_details.as_ref(),
                    summary,
                );
            }
        };
        let merge_tikv_cpu_time = || {
            if let Some(cpu_usage) = &self.cpu_usage {
                cpu_usage.merge_tikv_cpu_time(
                    i64::try_from(cop_stats.time_detail.process_time.as_nanos()).unwrap_or(i64::MAX),
                );
            }
        };
        let Some(summaries) = execution_summaries else {
            // No response came with these: they neither expect summaries nor
            // replay those of the last one.
            if metadata.store_type == tidb_kv::StoreType::TiKv {
                record_root(None);
            }
            merge_tikv_cpu_time();
            return Ok(());
        };

        let valid = |summary: &ExecutorExecutionSummary| {
            summary.time_processed_ns.is_some()
                && summary.num_produced_rows.is_some()
                && summary.num_iterations.is_some()
        };
        // If has_executor is true, the summary is returned from TiFlash.
        let has_executor = summaries
            .iter()
            .find(|summary| valid(summary))
            .is_some_and(|summary| summary.executor_id.is_some());
        if metadata.store_type == tidb_kv::StoreType::TiFlash
            && !self.ruv2_metrics.as_ref().is_some_and(|metrics| metrics.bypass())
        {
            if let Some(ru_details) = &self.ru_details {
                tidb_execdetails::tiflash_stats::merge_tiflash_ru_consumption(summaries, ru_details)
                    .map_err(|error| error.to_string())?;
            }
        }
        merge_tikv_cpu_time();
        let log_mismatch = |message| {
            tidb_log::warn(
                message,
                &[
                    tidb_log::Field::new("expected", tidb_log::Value::I64(plan_ids.len() as i64)),
                    tidb_log::Field::new("received", tidb_log::Value::I64(summaries.len() as i64)),
                ],
            );
        };
        if metadata.store_type == tidb_kv::StoreType::TiKv {
            if !has_executor {
                if !coll.record_tikv_cop_response(
                    plan_ids,
                    store_type,
                    scan,
                    &cop_stats.time_detail,
                    cop_stats.read_pool_task_details.as_ref(),
                    summaries,
                ) {
                    log_mismatch("invalid cop task execution summaries");
                }
                return Ok(());
            }
            let cop_plan_ids: Vec<i64> = plan_ids.iter().map(|&plan_id| plan_id as i64).collect();
            coll.record_expected_cop_response_summaries(&cop_plan_ids);
            if summaries.len() != plan_ids.len() || !summaries.iter().all(valid) {
                coll.invalidate_cop_response_summaries(&cop_plan_ids);
                log_mismatch("invalid cop task execution summaries");
                return Ok(());
            }
        } else if !has_executor && summaries.len() != plan_ids.len() {
            // TiFlash streaming responses carry positional execution
            // summaries only in the last response, so an empty summary slice
            // is expected.
            if metadata.store_type != tidb_kv::StoreType::TiFlash || !summaries.is_empty() {
                log_mismatch("invalid cop task execution summaries length");
            }
            return Ok(());
        }
        if has_executor {
            record_root(None);
            record_execution_summaries_for_tiflash_tasks(&**coll, summaries, store_type, plan_ids);
            // Report MPP cross AZ network traffic bytes to the resource
            // control manager.
            let inter_zone_bytes = coll.get_stmt_cop_runtime_stats().tiflash_network_stats.get().map_or(0, |stats| {
                stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_inter_zone_traffic_bytes()
            });
            if let Some(controller) = self.resource_controller.as_ref().filter(|_| inter_zone_bytes > 0) {
                controller.report_consumption(
                    &self.resource_group_name,
                    &tidb_proto::resource_manager::Consumption {
                        read_cross_az_traffic_bytes: inter_zone_bytes,
                        ..Default::default()
                    },
                );
            }
            return Ok(());
        }
        for (index, (summary, plan_id)) in summaries.iter().zip(plan_ids.iter()).enumerate() {
            let summary = valid(summary).then_some(summary);
            if index + 1 == plan_ids.len() {
                record_root(summary);
            } else if let Some(summary) = summary.filter(|_| *plan_id > 0) {
                coll.record_one_cop_task(*plan_id as i64, store_type, summary);
            }
        }
        Ok(())
    }

    /// Go `selectResult.recordCopRuntimeStatsForRaw`: one raw response's
    /// statistics, without decoding it, attributed to the root plan.
    pub(crate) fn record_cop_runtime_stats_for_raw(
        &self,
        metadata: &crate::SelectResultMetadata,
        stats: &mut Option<Box<SelectResultRuntimeStats>>,
        cop_info: CopInfoOf<'_>,
        cop_stats: &ResponseRuntimeStats,
    ) {
        // The raw path does not measure local fetch time for statement
        // Cop_time.
        self.merge_cop_exec_details(cop_stats, StdDuration::ZERO);
        self.merge_read_pool_task_details(cop_stats.read_pool_task_details.as_ref());
        let Some(root_plan_id) = metadata.root_plan_id.filter(|plan_id| *plan_id > 0) else {
            return;
        };
        SelectResultRuntimeStats::get_or_create_runtime_stats(stats, metadata, cop_info).merge_cop_runtime_stats(cop_stats);
        self.runtime_stats_coll.record_cop_stats(
            root_plan_id as i64,
            metadata.store_type,
            cop_stats.scan_detail.as_ref(),
            cop_stats.time_detail,
            cop_stats.read_pool_task_details.as_ref(),
            None,
        );
    }

    /// Go `fetchRespWithIntermediateResults`' deferred coprocessor-cache
    /// telemetry: the cumulative hit ratio after a fetch.
    pub(crate) fn record_copr_cache_hit_ratio(&self, stats: Option<&SelectResultRuntimeStats>) {
        use std::sync::atomic::Ordering::Relaxed;
        use tidb_metrics::telemetry as counts;
        // Ignore internal sql.
        let Some(stats) = stats.filter(|stats| !self.in_restricted_sql && stats.cop_resp_count() > 0) else {
            return;
        };
        let ratio = stats.calc_cache_hit();
        for (floor, count) in [
            (1.0, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE100_COUNT),
            (0.8, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE80_COUNT),
            (0.4, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE40_COUNT),
            (0.2, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE20_COUNT),
            (0.1, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE10_COUNT),
            (0.01, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE1_COUNT),
            (0.0, &counts::CURRENT_COPR_CACHE_HIT_RATIO_GTE0_COUNT),
        ] {
            if ratio >= floor {
                count.fetch_add(1, Relaxed);
            }
        }
    }
}

/// Go `FillDummySummariesForTiFlashTasks`: a dummy summary for every plan
/// no execution summary was recorded on, so that each TiFlash plan shows
/// its cop stats.
pub fn fill_dummy_summaries_for_tiflash_tasks(
    runtime_stats_coll: &dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource,
    store_type: tidb_kv::store_type::StoreType,
    all_plan_ids: &[isize],
    recorded_plan_ids: &std::collections::HashSet<i64>,
) {
    let dummy_summary = tidb_proto::ExecutorExecutionSummary {
        time_processed_ns: Some(0),
        num_produced_rows: Some(0),
        num_iterations: Some(0),
        executor_id: None,
        ..Default::default()
    };
    for plan_id in all_plan_ids {
        let plan_id = *plan_id as i64;
        if !recorded_plan_ids.contains(&plan_id) {
            runtime_stats_coll.record_one_cop_task(plan_id, store_type, &dummy_summary);
        }
    }
}

/// Go `recordExecutionSummariesForTiFlashTasks`: the summaries TiFlash
/// names by executor ID, then the dummies of the plans none of them named.
pub fn record_execution_summaries_for_tiflash_tasks(
    runtime_stats_coll: &dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource,
    execution_summaries: &[tidb_proto::ExecutorExecutionSummary],
    store_type: tidb_kv::store_type::StoreType,
    all_plan_ids: &[isize],
) {
    let mut recorded_plan_ids = std::collections::HashSet::new();
    for detail in execution_summaries {
        if detail.time_processed_ns.is_some()
            && detail.num_produced_rows.is_some()
            && detail.num_iterations.is_some()
        {
            recorded_plan_ids.insert(runtime_stats_coll.record_one_cop_task(-1, store_type, detail));
        }
    }
    fill_dummy_summaries_for_tiflash_tasks(runtime_stats_coll, store_type, all_plan_ids, &recorded_plan_ids);
}

#[cfg(test)]
mod update_cop_runtime_stats_tests {
    use super::*;
    use crate::{select_with_runtime_stats, SelectInput, SelectResultMetadata};
    use tidb_execdetails::runtime_stats::RuntimeStatsColl;
    use tidb_kv::StoreType;

    /// One select result over `ctx`.
    struct Reader<'a> {
        ctx: &'a DistSqlStats,
        stats: Option<Box<SelectResultRuntimeStats>>,
    }

    impl<'a> Reader<'a> {
        fn of(ctx: &'a DistSqlStats) -> Self {
            Self { ctx, stats: None }
        }

        fn update(
            &mut self,
            metadata: &SelectResultMetadata,
            cop_stats: &ResponseRuntimeStats,
            summaries: Option<&[ExecutorExecutionSummary]>,
        ) {
            self.ctx
                .update_cop_runtime_stats(metadata, &mut self.stats, &|| None, cop_stats, summaries)
                .unwrap();
        }
    }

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
        let coll = Arc::new(RuntimeStatsColl::new(None));
        let ctx = DistSqlStats::new(Arc::clone(&coll));
        let mut reader = Reader::of(&ctx);
        reader.update(&metadata(vec![5, 6], 7),
            &sample(), Some(&[summary(12, 1), summary(1, 1)]));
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
        static REPORTED: std::sync::Mutex<Vec<(String, u64)>> = std::sync::Mutex::new(Vec::new());
        let coll = Arc::new(RuntimeStatsColl::new(None));
        struct Recorder;
        impl super::ResourceGroupController for Recorder {
            fn has_limited_burst(&self, _: &str) -> Option<bool> {
                None
            }
            fn report_consumption(&self, name: &str, consumption: &tidb_proto::resource_manager::Consumption) {
                REPORTED.lock().unwrap().push((name.to_owned(), consumption.read_cross_az_traffic_bytes));
            }
        }
        let ctx = DistSqlStats {
            resource_group_name: "cross-zone".into(),
            resource_controller: Some(Arc::new(Recorder)),
            ..DistSqlStats::new(coll)
        };
        let mut reader = Reader::of(&ctx);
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
        reader.update(&metadata, &sample(), Some(&[from_tiflash(0)]));
        assert!(REPORTED.lock().unwrap().is_empty());
        reader.update(&metadata, &sample(), Some(&[from_tiflash(300)]));
        assert_eq!(*REPORTED.lock().unwrap(), [("cross-zone".to_owned(), 300)]);

        let small_reads =
            || tikv_client::metrics::global_metrics().histogram("TiKVSmallReadDuration").unwrap().get_sample_count();
        let before = small_reads();
        let mut read = sample();
        read.time_detail.kv_read_wall_time = StdDuration::from_millis(3);
        reader.update(&metadata, &read, Some(&[]));
        assert!(small_reads() > before);
        // A response that read no keys and measured no read time is no read.
        let before = small_reads();
        let mut nothing = sample();
        nothing.scan_detail.as_mut().unwrap().processed_keys = 0;
        reader.update(&metadata, &nothing, Some(&[]));
        assert_eq!(small_reads(), before);
    }

    /// Go's `malformed` arm: a summary slice that does not line up with
    /// `copPlanIDs` records nothing, and a response without summaries still
    /// records its request-root scan evidence.
    #[test]
    fn malformed_summaries_record_nothing_and_missing_ones_keep_root_evidence() {
        let coll = Arc::new(RuntimeStatsColl::new(None));
        let ctx = DistSqlStats::new(Arc::clone(&coll));
        let mut reader = Reader::of(&ctx);
        reader.update(&metadata(vec![5, 6], 7),
            &sample(), Some(&[summary(12, 1)]));
        assert!(coll.get_cop_stats(5).is_none());
        assert!(coll.get_cop_stats(6).is_none());
        reader.update(&metadata(vec![5, 6], 7), &sample(), Some(&[]));
        assert!(coll.get_cop_stats(5).is_none());
        let root = coll.get_cop_stats(6).unwrap();
        assert!(root
            .lock()
            .unwrap()
            .string()
            .starts_with(", scan_detail: {total_process_keys: 12"));
        // Go's first gate: no root plan, nothing recorded.
        reader.update(&metadata(vec![8], 0),
            &sample(), Some(&[summary(1, 1)]));
        assert!(coll.get_cop_stats(8).is_none());
    }

    /// Go `TestUpdateCopRuntimeStats`' summary evidence: every consumed TiKV
    /// response expects one summary per cop plan, recorded before the
    /// summaries are validated; a response with none leaves the plan
    /// incomplete while earlier rows stay usable, and a truncated vector
    /// poisons every plan slot.
    #[test]
    fn cop_responses_record_checked_summary_evidence() {
        let coll = Arc::new(RuntimeStatsColl::new(None));
        let ctx = DistSqlStats::new(Arc::clone(&coll));
        let mut reader = Reader::of(&ctx);
        let one_plan = metadata(vec![1234], 1234);
        let with_size = |processed_keys_size| ResponseRuntimeStats {
            callee_address: "callee".to_owned(),
            scan_detail: Some(tikv_client::util::ScanDetail {
                processed_keys_size,
                ..tikv_client::util::ScanDetail::default()
            }),
            ..ResponseRuntimeStats::default()
        };
        reader.update(&one_plan, &with_size(0), Some(&[summary(1, 1)]));
        let snapshot = coll.get_cop_rows_snapshot(1234);
        assert!(snapshot.complete());
        assert_eq!(snapshot.rows, 1);

        // multiple responses
        reader.update(&one_plan, &with_size(2), Some(&[summary(2, 1)]));
        let snapshot = coll.get_cop_rows_snapshot(1234);
        assert!(snapshot.complete());
        assert_eq!(snapshot.rows, 3);
        assert_eq!(snapshot.observed_summaries, 2);

        // A consumed response with no summary stays marked incomplete while
        // rows from the two valid responses stay usable.
        reader.update(&one_plan, &with_size(3), Some(&[]));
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
        reader.update(&two_plans, &with_size(0), Some(&[summary(1, 1), summary(2, 1)]));
        reader.update(&two_plans, &with_size(0), Some(&[summary(1, 1)]));
        for plan_id in [1234, 1235] {
            let snapshot = coll.get_cop_rows_snapshot(plan_id);
            assert!(snapshot.invalid, "{plan_id}");
            assert!(!snapshot.observed(), "{plan_id}");
        }
    }

    /// Go `TestUpdateCopRuntimeStats`' close-time half: statistics that came
    /// with no response neither add an expectation nor replay a summary, and
    /// keep their scan, backoff and CPU time.
    #[test]
    fn unconsumed_stats_expect_no_summaries() {
        let coll = Arc::new(RuntimeStatsColl::new(None));
        let cpu_usage = Arc::new(tidb_ppcpuusage::SqlCpuUsages::default());
        let ctx = DistSqlStats { cpu_usage: Some(Arc::clone(&cpu_usage)), ..DistSqlStats::new(Arc::clone(&coll)) };
        let mut reader = Reader::of(&ctx);
        let plan = metadata(vec![1234], 1234);
        let with_size = |processed_keys_size| ResponseRuntimeStats {
            callee_address: "callee".to_owned(),
            backoff_sleep_ns: vec![("RegionMiss".to_owned(), 100)],
            scan_detail: Some(tikv_client::util::ScanDetail { processed_keys_size, ..Default::default() }),
            time_detail: tikv_client::util::TimeDetail {
                process_time: StdDuration::from_nanos(30),
                ..Default::default()
            },
            ..ResponseRuntimeStats::default()
        };
        reader.update(&plan, &with_size(5), Some(&[summary(2, 1)]));
        let before = coll.get_cop_rows_snapshot(1234);
        reader.update(&plan, &with_size(7), None);
        assert_eq!(coll.get_cop_rows_snapshot(1234), before);
        assert_eq!(coll.get_cop_scan_detail(1234).unwrap().processed_keys_size, 12);
        let stats = reader.stats.as_deref().unwrap();
        assert_eq!(stats.backoff_sleep()["RegionMiss"], StdDuration::from_nanos(200));
        assert_eq!(cpu_usage.get_cpu_usages().tikv_cpu_time, 60);

        // Neither the callee nor an RPC: nothing answered, nothing recorded.
        let mut unanswered = with_size(9);
        unanswered.callee_address.clear();
        reader.update(&plan, &unanswered, None);
        assert_eq!(coll.get_cop_scan_detail(1234).unwrap().processed_keys_size, 12);
        assert_eq!(cpu_usage.get_cpu_usages().tikv_cpu_time, 60);
    }

    /// Go `updateCopRuntimeStats`: TiFlash's reported RU joins the
    /// statement's unless its RU v2 metrics bypass it, and one that does not
    /// decode is the statement's error.
    #[test]
    fn tiflash_ru_is_merged_into_the_statement() {
        let plan = select_with_runtime_stats(
            SelectInput { store_type: StoreType::TiFlash, ..SelectInput::default() },
            vec![5],
            7,
        );
        let with_ru = |ru_consumption: Vec<u8>| ExecutorExecutionSummary {
            ru_consumption: Some(ru_consumption.into()),
            ..summary(1, 1)
        };
        let consumption = prost::Message::encode_to_vec(&tidb_proto::resource_manager::Consumption {
            r_r_u: 3.0,
            ..Default::default()
        });
        let ru_details = Arc::new(tikv_client::RuDetails::new());
        let mut ctx = DistSqlStats {
            ru_details: Some(Arc::clone(&ru_details)),
            ..DistSqlStats::new(Arc::new(RuntimeStatsColl::new(None)))
        };
        Reader::of(&ctx).update(&plan, &sample(), Some(&[with_ru(consumption.clone())]));
        assert_eq!(ru_details.read_ru(), 3.0);
        assert!(ctx
            .update_cop_runtime_stats(&plan, &mut None, &|| None, &sample(), Some(&[with_ru(vec![0xff])]))
            .is_err());

        let bypassing = tidb_execdetails::ruv2_metrics::RUV2Metrics::default();
        bypassing.set_bypass(true);
        ctx.ruv2_metrics = Some(Arc::new(bypassing));
        Reader::of(&ctx).update(&plan, &sample(), Some(&[with_ru(consumption)]));
        assert_eq!(ru_details.read_ru(), 3.0);
    }
}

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

//! Go `pkg/ttl/ttlworker/config.go`.

use std::time::Duration;

use crate::Store;

/// Go `jobManagerLoopTickerInterval`.
pub const JOB_MANAGER_LOOP_TICKER_INTERVAL: Duration = Duration::from_secs(10);
/// Go `updateInfoSchemaCacheInterval`.
pub const UPDATE_INFO_SCHEMA_CACHE_INTERVAL: Duration = Duration::from_secs(2 * 60);
/// Go `updateTTLTableStatusCacheInterval`.
pub const UPDATE_TTL_TABLE_STATUS_CACHE_INTERVAL: Duration = Duration::from_secs(2 * 60);
/// Go `ttlInternalSQLTimeout`.
pub const TTL_INTERNAL_SQL_TIMEOUT: Duration = Duration::from_secs(30);
/// Go `resizeWorkersInterval`.
pub const RESIZE_WORKERS_INTERVAL: Duration = Duration::from_secs(30);
/// Go `splitScanCount`.
pub const SPLIT_SCAN_COUNT: usize = 64;
/// Go `ttlJobTimeout`.
pub const TTL_JOB_TIMEOUT: Duration = Duration::from_secs(6 * 60 * 60);
/// Go `taskManagerLoopTickerInterval`.
pub const TASK_MANAGER_LOOP_TICKER_INTERVAL: Duration = Duration::from_secs(60);
/// Go `ttlTaskHeartBeatTickerInterval`.
pub const TTL_TASK_HEART_BEAT_TICKER_INTERVAL: Duration = Duration::from_secs(60);
/// Go `ttlGCInterval`.
pub const TTL_GC_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Go `failpoint.Inject(name, func(val) time.Duration { return
/// time.Duration(val.(int)) })`: the failpoint's nanoseconds, else `default`.
fn interval(name: &str, default: Duration) -> Duration {
    let mut interval = default;
    tidb_failpoint::inject(name, |value| {
        interval = Duration::from_nanos(u64::try_from(value.int()).unwrap_or(0));
    });
    interval
}

/// Go `getCheckJobInterval`.
pub fn get_check_job_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/check-job-interval",
        JOB_MANAGER_LOOP_TICKER_INTERVAL,
    )
}

/// Go `getHeartbeatInterval`.
pub fn get_heartbeat_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/heartbeat-interval",
        JOB_MANAGER_LOOP_TICKER_INTERVAL,
    )
}

/// Go `getJobManagerLoopSyncTimerInterval`.
pub fn get_job_manager_loop_sync_timer_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/sync-timer",
        Duration::from_secs(1),
    )
}

/// Go `getUpdateInfoSchemaCacheInterval`.
pub fn get_update_info_schema_cache_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/update-info-schema-cache-interval",
        UPDATE_INFO_SCHEMA_CACHE_INTERVAL,
    )
}

/// Go `getUpdateTTLTableStatusCacheInterval`.
pub fn get_update_ttl_table_status_cache_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/update-status-table-cache-interval",
        UPDATE_TTL_TABLE_STATUS_CACHE_INTERVAL,
    )
}

/// Go `getResizeWorkersInterval`.
pub fn get_resize_workers_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/resize-workers-interval",
        RESIZE_WORKERS_INTERVAL,
    )
}

/// Go `getTaskManagerLoopCheckTaskInterval`.
pub fn get_task_manager_loop_check_task_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/check-task-interval",
        Duration::from_secs(5),
    )
}

/// Go `getTaskManagerLoopTickerInterval`.
pub fn get_task_manager_loop_ticker_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/task-manager-loop-interval",
        TASK_MANAGER_LOOP_TICKER_INTERVAL,
    )
}

/// Go `getTaskManagerHeartBeatInterval`.
pub fn get_task_manager_heart_beat_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/task-manager-heartbeat-interval",
        TTL_TASK_HEART_BEAT_TICKER_INTERVAL,
    )
}

/// Go `getCheckJobTriggeredInterval`.
pub fn get_check_job_triggered_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/check-job-triggered-interval",
        Duration::from_secs(2),
    )
}

/// Go `getTTLGCInterval`.
pub fn get_ttl_gc_interval() -> Duration {
    interval(
        "github.com/pingcap/tidb/pkg/ttl/ttlworker/gc-interval",
        TTL_GC_INTERVAL,
    )
}

/// Go `getScanSplitCnt`: at least `splitScanCount`, or one range per TiKV
/// store when there are more.
pub fn get_scan_split_cnt(store: &Store) -> usize {
    match store.as_ref().and_then(|store| store.tikv_store_count()) {
        Some(tikv_cnt) if tikv_cnt > SPLIT_SCAN_COUNT => tikv_cnt,
        _ => SPLIT_SCAN_COUNT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each getter's failpoint returns its `time.Duration(val.(int))`.
    #[test]
    fn interval_failpoints_override_the_defaults() {
        assert_eq!(get_check_job_interval(), JOB_MANAGER_LOOP_TICKER_INTERVAL);
        let _guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ttl/ttlworker/check-job-interval",
            "return(100000000)",
        );
        assert_eq!(get_check_job_interval(), Duration::from_millis(100));
        assert_eq!(get_heartbeat_interval(), JOB_MANAGER_LOOP_TICKER_INTERVAL);
    }
}

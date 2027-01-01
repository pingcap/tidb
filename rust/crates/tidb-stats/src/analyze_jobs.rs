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

//! Analyze-job status and progress metadata from `pkg/statistics/analyze_jobs.go`.
//!
//! This leaf owns the source's shared job values and concurrent processed-row
//! counter. Persistence and lifecycle stay in their Go-shaped executor and
//! statistics-handle owners rather than being duplicated here.

use std::sync::atomic::{AtomicI64, Ordering};
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use tidb_datatype::Time;

/// Analyze job has been queued but has not started.
pub const ANALYZE_PENDING: &str = "pending";

/// Analyze job is currently running.
pub const ANALYZE_RUNNING: &str = "running";

/// Analyze job completed successfully.
pub const ANALYZE_FINISHED: &str = "finished";

/// Analyze job completed with an error.
pub const ANALYZE_FAILED: &str = "failed";

/// A processed-row delta large enough to be persisted by the source.
pub const MAX_DELTA: i64 = 10_000_000;

/// Minimum interval between persisted processed-row updates.
pub const DUMP_TIME_INTERVAL: Duration = Duration::from_secs(5);

/// Go's `time.Time{}` value: midnight UTC on 0001-01-01.
pub fn go_zero_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(1, 1, 1, 0, 0, 0)
        .single()
        .expect("year 1 is representable by chrono")
}

/// Go `JobType`: whether finishing a job also flushes its residual
/// processed-row count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobType {
    /// Go `TableAnalysisJob`: a table, partition, or independent-index
    /// analysis.
    TableAnalysisJob = 1,
    /// Go `GlobalStatsMergeJob`: a partition-to-global statistics merge.
    GlobalStatsMergeJob,
}

/// One persisted row selected for Go's `SHOW ANALYZE STATUS` helper.
#[derive(Clone, Debug, PartialEq)]
pub struct AnalyzeStatusJob {
    /// `table_schema`.
    pub table_schema: String,
    /// `table_name`.
    pub table_name: String,
    /// `partition_name`.
    pub partition_name: String,
    /// `job_info`.
    pub job_info: String,
    /// `processed_rows`.
    pub processed_rows: i64,
    /// UTC `start_time`, if the job has started.
    pub start_time: Option<Time>,
    /// UTC `end_time`, if the job has finished.
    pub end_time: Option<Time>,
    /// The analyze-job state label.
    pub state: String,
    /// A terminal failure diagnostic.
    pub fail_reason: Option<String>,
    /// TiDB instance address.
    pub instance: String,
    /// The owning connection while the job is active.
    pub process_id: Option<u64>,
}

/// Thread-safe processed-row progress for one analyze job.
#[derive(Debug)]
pub struct AnalyzeProgress {
    last_dump_time: Mutex<DateTime<Utc>>,
    delta_count: AtomicI64,
}

impl Default for AnalyzeProgress {
    fn default() -> Self {
        Self {
            last_dump_time: Mutex::new(go_zero_time()),
            delta_count: AtomicI64::new(0),
        }
    }
}

impl AnalyzeProgress {
    /// Adds rows using the current wall-clock time.
    pub fn update(&self, row_count: i64) -> i64 {
        self.update_at(row_count, Utc::now())
    }

    /// Adds rows at an explicit time, preserving the source update boundary.
    ///
    /// The explicit timestamp keeps source-backed tests deterministic while
    /// [`Self::update`] remains the production-shaped API.
    pub fn update_at(&self, row_count: i64, now: DateTime<Utc>) -> i64 {
        let new_count = self
            .delta_count
            .fetch_add(row_count, Ordering::SeqCst)
            .wrapping_add(row_count);
        let mut last_dump_time = self
            .last_dump_time
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let elapsed = now.signed_duration_since(*last_dump_time);
        if new_count > MAX_DELTA
            && elapsed > TimeDelta::seconds(DUMP_TIME_INTERVAL.as_secs() as i64)
        {
            self.delta_count.store(0, Ordering::SeqCst);
            *last_dump_time = now;
            return new_count;
        }
        0
    }

    /// Returns rows accumulated since the last persisted update.
    pub fn get_delta_count(&self) -> i64 {
        self.delta_count.load(Ordering::SeqCst)
    }

    /// Sets the timestamp of the last persisted update.
    pub fn set_last_dump_time(&self, time: DateTime<Utc>) {
        let mut last_dump_time = self
            .last_dump_time
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *last_dump_time = time;
    }

    /// Returns the timestamp of the last persisted update.
    pub fn get_last_dump_time(&self) -> DateTime<Utc> {
        *self
            .last_dump_time
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Go `AnalyzeJob`: one row of `mysql.analyze_jobs`, published before its
/// analysis starts. Go's `SampleRateReason` is left out: nothing sets it.
#[derive(Debug, Default)]
pub struct AnalyzeJob {
    /// Go `ID`: the row's, once inserted.
    pub id: Option<u64>,
    /// Go `DBName`, stored in `table_schema`.
    pub db_name: String,
    /// Go `TableName`, stored in `table_name`.
    pub table_name: String,
    /// Go `PartitionName`, empty for a nonpartition/global job.
    pub partition_name: String,
    /// Go `JobInfo`.
    pub job_info: String,
    /// Go `Progress`.
    pub progress: AnalyzeProgress,
    /// Go `StartTime` and `EndTime`, which the job's worker sets.
    times: Mutex<[Option<DateTime<Utc>>; 2]>,
}

impl AnalyzeJob {
    /// The job of a physical table, not inserted yet.
    #[must_use]
    pub fn new(db_name: &str, table_name: &str, partition_name: &str, job_info: String) -> Self {
        Self {
            db_name: db_name.to_owned(),
            table_name: table_name.to_owned(),
            partition_name: partition_name.to_owned(),
            job_info,
            ..Self::default()
        }
    }

    /// Go `job.StartTime = time.Now()`, which is also the time of the
    /// progress's last dump.
    pub fn start(&self) -> DateTime<Utc> {
        let now = Utc::now();
        self.progress.set_last_dump_time(now);
        self.times.lock().unwrap_or_else(|poisoned| poisoned.into_inner())[0] = Some(now);
        now
    }

    /// Go `job.EndTime = time.Now()`.
    pub fn end(&self) -> DateTime<Utc> {
        let now = Utc::now();
        self.times.lock().unwrap_or_else(|poisoned| poisoned.into_inner())[1] = Some(now);
        now
    }

    /// `StartTime` and `EndTime`, each Go's zero time until it is set.
    pub fn start_and_end_time(&self) -> [DateTime<Utc>; 2] {
        let times = *self.times.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        times.map(|time| time.unwrap_or_else(go_zero_time))
    }
}

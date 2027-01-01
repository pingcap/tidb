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

//! Go `types.AnalyzeJobRecorder`.

use tidb_stats::analyze_jobs::{AnalyzeJob, JobType};

/// Go `types.AnalyzeJobRecorder`: writes the analyze jobs of one statement to
/// `mysql.analyze_jobs`. All but the insertion skip a job without an ID, log
/// their errors, and never change the result of `ANALYZE`.
pub trait AnalyzeJobRecorder: Send + Sync {
    /// Go `InsertAnalyzeJob`: gives the job, which process `proc_id` of
    /// `instance` runs, its ID.
    ///
    /// # Errors
    ///
    /// When the row cannot be written.
    fn insert_analyze_job(&self, job: &mut AnalyzeJob, instance: &str, proc_id: u64) -> Result<(), String>;
    /// Go `StartAnalyzeJob`.
    fn start_analyze_job(&self, job: &AnalyzeJob);
    /// Go `UpdateAnalyzeJobProgress`: writes the processed rows once enough
    /// came together.
    fn update_analyze_job_progress(&self, job: &AnalyzeJob, row_count: i64);
    /// Go `FinishAnalyzeJob`, flushing a table job's remaining progress.
    fn finish_analyze_job(&self, job: &AnalyzeJob, fail_reason: Option<&str>, analyze_type: JobType);
}

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//! The cluster's DDL jobs for `ADMIN SHOW DDL JOBS` and
//! `information_schema.DDL_JOBS`: Go's `DDLJobRetriever.initial` reads the
//! running jobs from `mysql.tidb_ddl_job` (`GetAllDDLJobs`) and the history
//! from the meta `DDLJobHistory` hash (`GetLastHistoryDDLJobsIterator`), in
//! a new transaction of the system session.

use std::sync::Arc;

use tidb_meta::transaction::{KvTransaction, Mutator};
use tidb_model::Job;
use tidb_store_driver_txn::transaction::{TikvStorage, StoreClient};
use tidb_kv::kv_storage::Storage as _;

/// Go `ddl.batchNumHistoryJobs`, the history read's page size.
const BATCH_NUM_HISTORY_JOBS: usize = 128;

/// Go `ddl`'s job history reader over the cluster's meta and job tables.
pub struct ClusterDdlJobHistoryStore<S: StoreClient> {
    opener: Arc<TikvStorage<S>>,
    /// Go `ddl.sessPool`'s sessions, which the job table is selected on.
    sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
}

impl<S: StoreClient> ClusterDdlJobHistoryStore<S> {
    /// A store over `opener`'s transactions and `sess_pool`'s sessions.
    pub fn new(
        opener: Arc<TikvStorage<S>>,
        sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    ) -> Self {
        Self { opener, sess_pool }
    }

    /// Go `GetAllDDLJobs`: `select job_meta from mysql.tidb_ddl_job ... order
    /// by job_id`.
    fn get_all_ddl_jobs(&self) -> Result<Vec<Job>, String> {
        let se = tidb_ddl_build::session_pool::pooled_session(self.sess_pool.as_ref()).map_err(|error| error.message)?;
        tidb_ddl::ddl_job_scheduler::get_jobs_by_sql(&se.session(), "1 order by job_id").map_err(|error| error.to_string())
    }
}

impl<S> tidb_ddl::ddl_history::DdlJobHistoryStore for ClusterDdlJobHistoryStore<S>
where
    S: StoreClient,
{
    fn ddl_jobs_with_filter(
        &self,
        filter: &tidb_ddl::ddl_history::DdlJobsFilter,
        max_num_jobs: Option<usize>,
    ) -> Result<(Vec<Job>, Vec<Job>), String> {
        let running = if filter.skip_running_jobs { Vec::new() } else { self.get_all_ddl_jobs()? };
        if filter.skip_history_jobs {
            return Ok((running, Vec::new()));
        }
        let mut transaction = self.opener.begin().map_err(|error| error.to_string())?;
        let history = (|| {
            let mut iterator = Mutator::new(KvTransaction::new(&mut *transaction)).get_last_history_ddl_jobs_iterator_with_filter::<Job>(
                filter.schema_names.clone(),
                filter.table_names.clone(),
                filter.min_job_id,
            )?;
            let mut history = Vec::new();
            loop {
                let wanted = max_num_jobs.map_or(BATCH_NUM_HISTORY_JOBS, |max| (max - history.len()).min(BATCH_NUM_HISTORY_JOBS));
                if wanted == 0 {
                    return Ok(history);
                }
                let mut page = Vec::new();
                iterator.get_last_jobs(wanted as i32, &mut page)?;
                let last_page = page.len() < wanted;
                history.extend(page);
                if last_page {
                    return Ok(history);
                }
            }
        })()
        .map_err(|error: tidb_meta::MetaError| error.to_string());
        let _ = transaction.rollback();
        Ok((running, history?))
    }

    fn iter_all_ddl_jobs(&self, finish_fn: &mut dyn FnMut(&[Job]) -> Result<bool, String>) -> Result<(), String> {
        if finish_fn(&self.get_all_ddl_jobs()?)? {
            return Ok(());
        }
        let mut transaction = self.opener.begin().map_err(|error| error.to_string())?;
        let mut finished = Ok(false);
        let read = tidb_ddl::ddl_history::iter_history_ddl_jobs(&Mutator::new(KvTransaction::new(&mut *transaction)), &mut |jobs| {
            finished = finish_fn(jobs);
            !matches!(finished, Ok(false))
        });
        let _ = transaction.rollback();
        read.map_err(|error| error.to_string())?;
        finished.map(drop)
    }

    fn get_ddl_info_with_new_txn(&self) -> Result<tidb_ddl::ddl_history::DdlInfo, String> {
        let se = tidb_ddl_build::session_pool::pooled_session(self.sess_pool.as_ref()).map_err(|error| error.message)?;
        let jobs = tidb_ddl::ddl_history::get_2_jobs_from_table(&se.session()).map_err(|error| error.to_string())?;
        drop(se);
        let mut transaction = self.opener.begin().map_err(|error| error.to_string())?;
        let schema_ver = Mutator::new(KvTransaction::new(&mut *transaction))
            .get_schema_version_with_non_empty_diff()
            .map_err(|error| error.to_string());
        let _ = transaction.rollback();
        Ok(tidb_ddl::ddl_history::DdlInfo {
            schema_ver: schema_ver?,
            jobs,
        })
    }

    fn scan_history_ddl_jobs(&self, start_job_id: i64, limit: i32) -> Result<Vec<Job>, String> {
        let mut transaction = self.opener.begin().map_err(|error| error.to_string())?;
        let jobs = tidb_ddl::ddl_history::scan_history_ddl_jobs(&Mutator::new(KvTransaction::new(&mut *transaction)), start_job_id, limit);
        let _ = transaction.rollback();
        jobs
    }
}

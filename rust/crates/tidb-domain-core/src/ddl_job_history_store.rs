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
use std::time::Duration;

use tidb_kv::{NewTxnStorage, NewTxnTransaction};
use tidb_meta::transaction::Mutator;
use tidb_model::Job;
use tidb_store_driver_txn::meta_txn::MetaTxnStorage;
use tidb_store_driver_txn::transaction::{RealOptimisticTransactionOpener, StoreClient};

/// Go `ddl.batchNumHistoryJobs`, the history read's page size.
const BATCH_NUM_HISTORY_JOBS: i32 = 128;

pub struct ClusterDdlJobHistoryStore<S: StoreClient> {
    opener: Arc<RealOptimisticTransactionOpener<S>>,
    timeout: Duration,
    /// Go `ddl.sessPool`'s sessions, which the job table is selected on.
    sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
}

impl<S: StoreClient> ClusterDdlJobHistoryStore<S> {
    pub fn new(
        opener: Arc<RealOptimisticTransactionOpener<S>>,
        timeout: Duration,
        sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    ) -> Self {
        Self {
            opener,
            timeout,
            sess_pool,
        }
    }
}

impl<S> tidb_ddl::ddl_history::DdlJobHistoryStore for ClusterDdlJobHistoryStore<S>
where
    S: StoreClient,
{
    fn all_ddl_jobs(&self) -> Result<(Vec<Job>, Vec<Job>), String> {
        self.ddl_jobs_with_filter(&tidb_ddl::ddl_history::DdlJobsFilter::default())
    }

    fn ddl_jobs_with_filter(
        &self,
        filter: &tidb_ddl::ddl_history::DdlJobsFilter,
    ) -> Result<(Vec<Job>, Vec<Job>), String> {
        // Go `GetAllDDLJobs`: `select job_meta from mysql.tidb_ddl_job ...
        // order by job_id`.
        let running = if filter.skip_running_jobs {
            Vec::new()
        } else {
            tidb_ddl::ddl_history::with_pool_session(self.sess_pool.as_ref(), |se| {
                tidb_ddl::ddl_job_scheduler::get_jobs_by_sql(se, "1 order by job_id")
                    .map_err(|error| error.to_string())
            })?
        };
        if filter.skip_history_jobs {
            return Ok((running, Vec::new()));
        }
        let mut storage = MetaTxnStorage::new(&self.opener, self.timeout);
        let mut transaction = storage.begin().map_err(|error| error.to_string())?;
        let history = (|| {
            let mut iterator = Mutator::new(&mut transaction)
                .get_last_history_ddl_jobs_iterator_with_filter::<Job>(
                    filter.schema_names.clone(),
                    filter.table_names.clone(),
                    filter.min_job_id,
                )?;
            let mut history = Vec::new();
            loop {
                let mut page = Vec::new();
                iterator.get_last_jobs(BATCH_NUM_HISTORY_JOBS, &mut page)?;
                let last_page = page.len() < BATCH_NUM_HISTORY_JOBS as usize;
                history.extend(page);
                if last_page {
                    return Ok(history);
                }
            }
        })()
        .map_err(|error: tidb_meta::MetaError| error.to_string());
        let _ = NewTxnTransaction::rollback(&mut transaction);
        Ok((running, history?))
    }

    fn get_ddl_info(&self) -> Result<tidb_ddl::ddl_history::DdlInfo, String> {
        // Go `get2JobsFromTable`: `not reorg order by job_id limit 1`, then
        // `reorg order by job_id limit 1`.
        let jobs = tidb_ddl::ddl_history::with_pool_session(self.sess_pool.as_ref(), |se| {
            let mut jobs = tidb_ddl::ddl_job_scheduler::get_jobs_by_sql(
                se,
                "not reorg order by job_id limit 1",
            )
            .map_err(|error| error.to_string())?;
            jobs.extend(
                tidb_ddl::ddl_job_scheduler::get_jobs_by_sql(se, "reorg order by job_id limit 1")
                    .map_err(|error| error.to_string())?,
            );
            Ok(jobs)
        })?;
        let mut storage = MetaTxnStorage::new(&self.opener, self.timeout);
        let mut transaction = storage.begin().map_err(|error| error.to_string())?;
        let schema_ver = Mutator::new(&mut transaction)
            .get_schema_version_with_non_empty_diff()
            .map_err(|error| error.to_string());
        let _ = NewTxnTransaction::rollback(&mut transaction);
        Ok(tidb_ddl::ddl_history::DdlInfo {
            schema_ver: schema_ver?,
            jobs,
        })
    }

    fn scan_history_ddl_jobs(&self, start_job_id: i64, limit: i32) -> Result<Vec<Job>, String> {
        let mut storage = MetaTxnStorage::new(&self.opener, self.timeout);
        let mut transaction = storage.begin().map_err(|error| error.to_string())?;
        let jobs = tidb_ddl::ddl_history::scan_history_ddl_jobs(
            &Mutator::new(&mut transaction),
            start_job_id,
            limit,
        );
        let _ = NewTxnTransaction::rollback(&mut transaction);
        jobs
    }
}

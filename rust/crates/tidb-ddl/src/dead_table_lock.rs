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

//! Go `ddl.startCleanDeadTableLock` (`pkg/ddl/ddl.go`) and
//! `util.DeadTableLockChecker` (`pkg/ddl/util/dead_table_lock_checker.go`):
//! the owner releases the table locks of servers that died holding them.

use tidb_gocontext::GoContext as _;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_ddl_jobsubmit::JobSpec;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_model::{ActionType, GoShared, JobArgsValue, SessionInfo, TableLockTpInfo};
use tidb_pd_client::EtcdClient;
use tidb_store_driver_txn::transaction::{StoreClient, TikvStorage};

use crate::job_submitter::JobSubmitter;
use crate::real_tikv_ddl::{get_history_job_by_id, DdlJobDoneChMap};

const DEFAULT_RETRY_CNT: usize = 5;
const DEFAULT_RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Go `startCleanDeadTableLock`'s ticker.
const CLEAN_DEAD_TABLE_LOCK_INTERVAL: Duration = Duration::from_secs(10);

/// Go `DeadTableLockChecker.getAliveServers`: the servers that keep a schema
/// version in etcd.
fn get_alive_servers(ctx: &tidb_gocontext::Context, etcd: &EtcdClient) -> Result<HashSet<String>, String> {
    let prefix = tidb_ddl_util::DDL_ALL_SCHEMA_VERSIONS;
    let mut last_error = String::new();
    for _ in 0..DEFAULT_RETRY_CNT {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        match etcd.get_prefix(prefix.as_bytes()) {
            Ok(entries) => {
                return Ok(entries
                    .iter()
                    .map(|(key, _)| {
                        let key = String::from_utf8_lossy(key);
                        let id = key.strip_prefix(prefix).and_then(|id| id.strip_prefix('/'));
                        id.unwrap_or(&key).to_owned()
                    })
                    .collect())
            }
            Err(error) => {
                last_error = error.to_string();
                tidb_ddl_logutil::ddl_logger().info(
                    "clean dead table lock get alive servers failed.",
                    &[crate::worker::zap_error(&last_error)],
                );
                ctx.sleep(DEFAULT_RETRY_INTERVAL);
            }
        }
    }
    Err(last_error)
}

/// Go `DeadTableLockChecker.GetDeadLockedTables`: the locked tables of each
/// session whose server is not alive.
fn get_dead_locked_tables(
    alive_servers: &HashSet<String>,
    info_schema: &SessionExtendedInfoSchema,
) -> Vec<(SessionInfo, Vec<TableLockTpInfo>)> {
    let mut dead: Vec<(SessionInfo, Vec<TableLockTpInfo>)> = Vec::new();
    for (_, table) in info_schema.locked_tables() {
        let info = table.meta();
        let info = info.read();
        let Some(lock) = info.lock.as_ref() else { continue };
        let lock = lock.read();
        for session in &lock.sessions {
            if alive_servers.contains(&session.server_id) {
                continue;
            }
            let table = TableLockTpInfo { schema_id: info.db_id, table_id: info.id, tp: lock.tp };
            match dead.iter_mut().find(|(holder, _)| holder == session) {
                Some((_, tables)) => tables.push(table),
                None => dead.push((session.clone(), vec![table])),
            }
        }
    }
    dead
}

/// What Go's loop reads off `ddl`.
pub(crate) struct DeadTableLockCleaner<S: StoreClient> {
    pub(crate) ctx: tidb_gocontext::Context,
    pub(crate) info_cache: Arc<InfoCache>,
    pub(crate) submitter: JobSubmitter,
    pub(crate) ddl_job_done_ch_map: Arc<DdlJobDoneChMap>,
    pub(crate) opener: Arc<TikvStorage<S>>,
    pub(crate) session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
}

impl<S: StoreClient> DeadTableLockCleaner<S> {
    /// Go `startCleanDeadTableLock`. Without etcd there are no other servers
    /// (Go's checker answers no dead lock).
    pub(crate) fn run(&self, owner: &dyn tidb_owner::Manager, etcd: &EtcdClient) {
        while !self.ctx.sleep(CLEAN_DEAD_TABLE_LOCK_INTERVAL) {
            if !owner.is_owner() {
                continue;
            }
            match get_alive_servers(&self.ctx, etcd) {
                Ok(alive_servers) => self.clean(&alive_servers),
                Err(error) => tidb_ddl_logutil::ddl_logger()
                    .info("get dead table lock failed.", &[crate::worker::zap_error(error)]),
            }
        }
    }

    /// One round of the loop: every dead session's locks are released.
    pub(crate) fn clean(&self, alive_servers: &HashSet<String>) {
        let info_schema = self.info_cache.get_latest();
        for (session, tables) in get_dead_locked_tables(alive_servers, &info_schema) {
            if let Err(error) = self.clean_dead_table_lock(&info_schema, tables, session) {
                tidb_ddl_logutil::ddl_logger()
                    .info("clean dead table lock failed.", &[crate::worker::zap_error(error)]);
            }
        }
    }

    /// Go `cleanDeadTableLock`: an UNLOCK TABLES job, waited for as
    /// `doDDLJob2` waits. Go's job names no table, so `SubmitBatch` refuses it
    /// and the locks stay (`docs/differences-from-go.md`); this one names them
    /// as `UnlockTables` does.
    fn clean_dead_table_lock(
        &self,
        info_schema: &SessionExtendedInfoSchema,
        unlock_tables: Vec<TableLockTpInfo>,
        session_info: SessionInfo,
    ) -> Result<(), String> {
        let mut job = tidb_model::Job::default();
        job.version = tidb_model::get_job_ver_in_use();
        job.schema_id = unlock_tables[0].schema_id;
        job.table_id = unlock_tables[0].table_id;
        job.type_ = ActionType::ACTION_UNLOCK_TABLE;
        job.binlog_info = Some(GoShared::new(tidb_model::HistoryInfo::default()));
        job.trace_info = Some(GoShared::new(tidb_model::TraceInfo::default()));
        job.involving_schema_info = tidb_goruntime::go_runtime::GoSharedSlice::from_vec(
            crate::cluster_ddl::table_lock::involving_schema_info(info_schema, &unlock_tables),
        );
        let args = tidb_model::LockTablesArgs { unlock_tables, session_info, ..Default::default() };
        let mut spec =
            JobSpec { job, args: JobArgsValue::LockTables(Some(GoShared::new(args))), id_allocated: false };
        crate::executor::add_default_week_format(&mut spec, &*self.session_pool.system_session());
        let (job_id, done) = crate::job_submitter::submit_job_without_waiting(
            &self.submitter,
            &self.ctx,
            &self.ctx,
            &self.ddl_job_done_ch_map,
            spec,
        )
        .map_err(|error| error.to_string())?;
        let result = self.wait_job(job_id, &done);
        self.ddl_job_done_ch_map.delete(&job_id);
        result
    }

    fn wait_job(&self, job_id: i64, done: &crate::real_tikv_ddl::JobDoneCh) -> Result<(), String> {
        let (interval, _) = crate::real_tikv_ddl::get_job_check_interval(ActionType::ACTION_UNLOCK_TABLE, 0);
        let mut signalled = false;
        loop {
            // The signal is read once; later rounds wait on the ticker alone.
            if signalled {
                self.ctx.sleep(interval);
            } else {
                signalled = done.wait_until(Instant::now() + interval);
            }
            if let Some(error) = self.ctx.err() {
                return Err(error.to_string());
            }
            let history = get_history_job_by_id(&*self.opener, job_id)
                .map_err(|error| error.to_string())?;
            if let Some(job) = history {
                return match job.error.as_ref() {
                    Some(error) if !job.state.is_synced() => Err(error.read().to_string()),
                    _ => Ok(()),
                };
            }
        }
    }
}

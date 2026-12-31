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

//! The session as Go's `sctx` of a plan replayer statement
//! (`tidb_executor::plan_replayer`) and of its dump
//! (`tidb_domain_core::domain::plan_replayer_dump`).

use tidb_datatype::Datum;
use tidb_domain::plan_replayer as replayer;
use tidb_domain_core::domain::plan_replayer::check_plan_replayer_task_exists;
use tidb_domain_core::domain::plan_replayer_dump::{dump_plan_replayer_info, DumpSession};
use tidb_domain_core::domain::Domain;
use tidb_driver_error::DriverError;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_terror::MysqlError;

use crate::Session;

impl Session {
    /// Go `domain.GetDomain(sctx)`.
    fn domain(&self) -> Option<std::sync::Arc<Domain>> {
        self.domain_services()?.domain.upgrade()
    }
}

/// Go `PlanReplayerExec`'s `sctx`.
impl tidb_executor::plan_replayer::PlanReplayerSession for Session {
    fn statement_read_ts(&self) -> Result<u64, DriverError> {
        match (self.historical_read_ts(), self.transaction_store()) {
            (Some(ts), _) => Ok(ts),
            (None, Some(store)) => Ok(store.stmt_read_ts()?),
            (None, None) => Ok(0),
        }
    }

    fn plan_replayer_load_info(&mut self) -> &mut Option<String> {
        &mut self.plan_replayer_load_info
    }

    fn plan_replayer_dump_info(
        &mut self,
    ) -> &mut Option<tidb_executor::plan_replayer::PlanReplayerDumpInfo> {
        &mut self.plan_replayer_dump_info
    }

    fn plan_replayer_session_vars(&self) -> replayer::PlanReplayerSessionVars {
        replayer::PlanReplayerSessionVars::new(&self.vars)
    }

    fn dump_plan_replayer_info(&mut self, task: &mut replayer::PlanReplayerDumpTask) -> Result<(), MysqlError> {
        let dom = self.domain().ok_or_else(|| MysqlError::unknown("the session has no domain"))?;
        let session = self.get_restricted_sql_executor();
        let sctx = DumpSession {
            sql: &session,
            restricted_sql: &session,
            vars: &session,
            sys_var_hidden_for_sem: &|name| session.sys_var_hidden_for_sem(name),
        };
        dump_plan_replayer_info(&dom, &sctx, task)
    }

    fn check_plan_replayer_task_exists(&mut self, sql_digest: &str, plan_digest: &str) -> Result<bool, MysqlError> {
        check_plan_replayer_task_exists(&self.get_restricted_sql_executor(), sql_digest, plan_digest)
    }

    fn set_last_plan_replayer_token(&mut self, token: String) {
        self.vars.last_plan_replayer_token = token;
    }

    fn exec_restricted_sql(&mut self, source: &str, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        Session::exec_restricted_sql(self, source, sql)
    }

    /// Go `GetPlanReplayerHandle().CollectPlanReplayerTask()` after a
    /// capture task is added or removed.
    fn collect_plan_replayer_task(&self) -> Result<(), DriverError> {
        match self.domain().as_ref().and_then(|dom| dom.get_plan_replayer_handle()) {
            Some(handle) => handle.collect_plan_replayer_task().map_err(DriverError::Mysql),
            None => Ok(()),
        }
    }

    fn parse_plan_replayer_sql(&self, sql: &str) -> Result<tidb_ast::Stmt, String> {
        self.parse_statement(sql).map_err(|error| error.error_string())
    }
}

impl tidb_executor::exec_stmt_observation::PlanReplayerCapture for Session {
    #[inline(never)] // seldom run: kept out of its hot caller
    fn plan_replayer_capture_tasks(&self) -> Option<Vec<tidb_replayer::PlanReplayerTaskKey>> {
        self.domain()?.get_plan_replayer_handle().map(|handle| handle.get_tasks())
    }

    fn send_task(&self, task: replayer::PlanReplayerDumpTask) {
        if let Some(handle) = self.domain().as_ref().and_then(|dom| dom.get_plan_replayer_handle()) {
            handle.send_task(task);
        }
    }

    fn session_binding_records(&self) -> Vec<Vec<String>> {
        self.session_bindings
            .get_all_session_bindings()
            .into_iter()
            .map(|binding| {
                vec![
                    binding.original_sql.clone(),
                    binding.bind_sql.clone(),
                    binding.db.clone(),
                    binding.status.to_owned(),
                    binding.create_time.clone(),
                    binding.update_time.clone(),
                    binding.charset.clone(),
                    binding.collation.clone(),
                    binding.source.to_owned(),
                ]
            })
            .collect()
    }
}

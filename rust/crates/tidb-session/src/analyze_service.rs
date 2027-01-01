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

//! `ANALYZE TABLE`'s executor lives in `tidb_executor::analyze::exec`
//! (Go `pkg/executor/analyze.go`); this is the session as it sees it.


impl tidb_executor::analyze::exec::AnalyzeExec for crate::Session {
    fn broadcast(&mut self, sql: &str) -> Result<(), tidb_driver_error::DriverError> {
        // The inherent `Session::broadcast`.
        crate::Session::broadcast(self, sql)
    }

    fn is_cross_ks(&self) -> bool {
        crate::Session::is_cross_ks(self)
    }

    fn drain_context_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        crate::Session::drain_context_warnings(self, ctx);
    }

    fn publish_table_delta(&self) {
        crate::Session::publish_table_delta(self);
    }


    fn append_routed_warning(&mut self, code: u16, message: String) {
        crate::Session::append_routed_warning(self, code, message);
    }

    fn append_routed_note(&mut self, code: u16, message: String) {
        crate::Session::append_routed_note(self, code, message);
    }

    fn table_info_by_name(&self, schema: &str, table: &str) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        match self.local_temporary_table(schema, table) {
            Some(local) => Some(local.meta()),
            None => self
                .catalog
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .table_info_by_name(schema, table).map(|(_, info)| info),
        }
    }

    fn get_txn_info_schema(
        &self,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, tidb_driver_error::DriverError> {
        self.with_planning_catalog(|is| Ok(is.clone()))
    }
}

impl crate::Session {
    /// What ANALYZE, which reads the tables at `snapshot_ts`, takes from this
    /// session.
    ///
    /// # Panics
    /// Without a statistics handle, which Go dereferences.
    pub(crate) fn analyze_session(&self, snapshot_ts: u64) -> tidb_executor::real_tikv_analyze::AnalyzeSession {
        tidb_executor::real_tikv_analyze::AnalyzeSession {
            store: std::sync::Arc::clone(self.get_store()),
            stats_handle: self.analyze_stats_handle().expect("ANALYZE runs in a session with a statistics handle"),
            snapshot_ts,
            snapshot_info_schema: self
                .snapshot_schema
                .as_ref()
                .filter(|_| self.is_cross_ks())
                .map(|(_, schema)| schema.clone()),
            resource_group: self.active_resource_group().to_owned(),
            instance: self.analyze_job_instance(),
            connection_id: self.connection_id(),
            sys_proc_tracker: self.domain_handle().map(|domain| domain.sys_proc_tracker()),
        }
    }
}

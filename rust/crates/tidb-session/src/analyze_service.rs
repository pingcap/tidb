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

    fn approximate_table_counts(
        &self,
    ) -> std::sync::Arc<dyn tidb_pdhelper::ApproximateTableCountProvider> {
        std::sync::Arc::clone(&self.approximate_table_counts)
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
            None => self.catalog_ignoring_poison().table_info_by_name(schema, table).map(|(_, info)| info),
        }
    }

    fn catalog_ignoring_poison(&self) -> tidb_goruntime::sync::MutexGuard<'_, tidb_infoschema::SessionExtendedInfoSchema> {
        self.catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

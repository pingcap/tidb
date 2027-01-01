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


//! The domain's pooled internal session as Go `pkg/bindinfo` reaches it
//! through `sessionctx.Context`, with the planner's hooks.

use tidb_ast::{QueryStmt, Stmt};
use tidb_bindinfo::binding_handle::BindingSessionContext;
use tidb_driver_error::{sql_exec_driver_error, DriverError};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_sessionctx::StmtContext;

use super::sessions::ClusterStatsSessionContext;

impl ClusterStatsSessionContext {
    /// `plan` over the planned query of `stmt`, in Go's
    /// `sctx.GetLatestInfoSchema()`.
    fn plan_explored<T>(
        &self,
        stmt: &Stmt,
        plan: impl FnMut(&QueryStmt, &SessionExtendedInfoSchema, &str, &StmtContext) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        let Stmt::Query(query) = stmt else {
            return Err(DriverError::unsupported("plan exploration plans only queries"));
        };
        self.state
            .with_open_session(|session| {
                session.node_conn().rebuild_catalog_if_stale();
                session.plan_explore_query(plan, query).map_err(Into::into)
            })
            .map_err(sql_exec_driver_error)
    }
}

impl BindingSessionContext for ClusterStatsSessionContext {
    fn record_relevant_opt_vars_and_fixes(&self, stmt: &Stmt) -> Result<(Vec<String>, Vec<u64>), DriverError> {
        self.plan_explored(stmt, |query, catalog, current_db, ctx| {
            tidb_executor::record_relevant_opt_vars_and_fixes(query, catalog, current_db, ctx)
        })
    }

    fn gen_brief_plan_with_sctx(&self, stmt: &Stmt) -> Result<(String, String, Vec<Vec<String>>), DriverError> {
        self.plan_explored(stmt, |query, catalog, current_db, ctx| {
            tidb_executor::gen_brief_plan(query, catalog, current_db, ctx)
        })
    }

    fn calculate_plan_digest(&self, stmt: &Stmt) -> Result<String, DriverError> {
        self.plan_explored(stmt, |query, catalog, current_db, ctx| {
            tidb_executor::calculate_plan_digest(query, catalog, current_db, ctx)
        })
    }

    fn table_info_by_name(&self, schema: &str, table: &str) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        self.with_session(|session| {
            let catalog = session.node.domain().catalog.get_latest();
            Ok(catalog.table_info_by_name(schema, table).map(|(_, info)| info))
        })
        .ok()
        .flatten()
    }

    fn processed_keys(&self) -> u64 {
        self.state.with_open_session(|session| Ok(session.statement_processed_keys())).unwrap_or_default()
    }
}

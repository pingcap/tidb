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

//! What `pkg/workloadlearning` does with a pooled system session.

use tidb_syssession::GetSessionVars as _;
use tidb_datatype::Datum;
use tidb_domain_core::sys_session::DomainSysSession;
use tidb_sqlescape::SqlArg;
use tidb_stats_handle_util::StatsSessionContext as _;
use tidb_syssession::SessionContext as _;

use super::sessions::ClusterStatsSessionContext;

impl tidb_workloadlearning::Session for ClusterStatsSessionContext {
    fn exec_restricted_sql(&self, sql: &str, args: &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>, String> {
        let context = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_WORKLOAD_LEARNING,
        );
        // Go passes no options, so the statement runs on its own pooled
        // session, not inside this session's transaction.
        self.restricted_sql_executor()
            .exec_restricted_sql(&context, &[], sql, args)
            .map(|(rows, _)| rows)
            .map_err(|error| error.to_string())
    }

    fn new_txn(&self) -> Result<(), String> {
        // Go `sessiontxn.NewTxn`: `EnterNewTxnDefault`, the session's
        // `tidb_txn_mode` -- pessimistic for an internal session.
        DomainSysSession::new_txn(self, tidb_kv::INTERNAL_TXN_WORKLOAD_LEARNING, true)
    }

    fn txn_start_ts(&self) -> Result<u64, String> {
        self.transaction_start_ts(true).map_err(|error| error.to_string())
    }

    fn commit_txn(&self) -> Result<(), String> {
        DomainSysSession::commit_txn(self)
    }

    fn enable_non_prepared_plan_cache(&self) {
        // A closed session has no variable to set.
        let _ = self.set_system_var(tidb_vardef::tidb_vars::TIDB_ENABLE_NON_PREPARED_PLAN_CACHE, "ON");
    }
}

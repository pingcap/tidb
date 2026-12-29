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

//! What Go's executors reach through the session's `Domain`
//! (`domain.GetDomain(sctx)`): the DDL owner that runs a job, the privilege
//! tables and their cache, the global variables, the analyzer and the
//! statistics handle. A cluster node
//! installs them on every session it opens; an in-process session has none,
//! its own catalog being the whole world.

use std::sync::Arc;

use tidb_executor::analyze::exec::AnalyzeService;
use tidb_executor::ddl_exec::DdlService;
use tidb_executor::stats_exec::StatsStatementService;
use crate::stored_state_service::{AccountService, SysvarService};
use crate::Session;

/// A service that carries the running statement's own state (its resource
/// group, its memory), built for each statement from the session it runs
/// on.
pub type StatementService<S> = Arc<dyn Fn(&Session) -> Box<S> + Send + Sync>;

/// The domain's services one session's executors use.
#[derive(Clone)]
pub struct DomainServices {
    /// Go `ddl.DDL` (`DoDDLJob`).
    pub ddl: Arc<dyn DdlService + Send + Sync>,
    /// The privilege tables, a system session to write them on, and the
    /// privilege cache's reload.
    pub accounts: Arc<dyn AccountService + Send + Sync>,
    /// `mysql.global_variables` (Go `SetGlobalSysVar`).
    pub sysvars: Arc<dyn SysvarService + Send + Sync>,
    /// Go `Handle.AnalyzeHandle()`.
    pub analyze: AnalyzeStatsHandle,
    /// The statistics handle's statement surface: LOAD STATS, FLUSH
    /// STATS_DELTA, DROP STATS and the statistics locks.
    pub stats: StatementService<dyn StatsStatementService>,
    /// Go `domain.GetDomain(sctx)`, for what the session reads off the
    /// domain itself (its plan replayer handle).
    pub domain: std::sync::Weak<tidb_domain_core::domain::Domain>,
}

/// Go `analyze.Handle`: the statistics handle that ANALYZE uses.
#[derive(Clone)]
pub struct AnalyzeStatsHandle {
    /// The analyzer and the statistics it saves (Go `AnalyzeExec`'s handle).
    pub exec: StatementService<dyn AnalyzeService>,
    /// What Go's `buildAnalyze` reads off the handle while it plans.
    pub plan: Arc<dyn AnalyzePlanService + Send + Sync>,
}

/// The statistics handle as Go's `buildAnalyze` reads it.
pub trait AnalyzePlanService {
    /// Go `statsHandle.GetPredicateColumns(tblInfo)`.
    ///
    /// # Errors
    ///
    /// The statistics read's failure.
    fn get_predicate_columns(&self, table: &tidb_model::TableInfo) -> Result<Vec<i64>, crate::DriverError>;
    /// Go `ExecRowsWithCtx(ctx, sctx, sql, args...)` in a session of
    /// `handle.SPool()`.
    ///
    /// # Errors
    ///
    /// The statement's failure.
    fn exec_rows(
        &self,
        ctx: &tidb_gocontext::Context,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, crate::DriverError>;
    /// Go `handle.AnalyzeVersionMatches(physicalIDs, version)`: whether the
    /// statistics of each of `table`'s physical tables are missing, pseudo
    /// or of `version`.
    ///
    /// # Errors
    ///
    /// The statistics read's failure.
    fn analyze_version_matches(
        &self,
        physical_ids: &[i64],
        table: &tidb_model::TableInfo,
        version: i64,
    ) -> Result<bool, crate::DriverError>;
}

impl Session {
    /// Installs the domain's services (a cluster node's
    /// `attach_connection`).
    pub fn install_domain_services(&mut self, services: DomainServices) {
        self.domain_services = Some(services);
    }

    /// The domain's services; `None` for an in-process session.
    #[must_use]
    pub fn domain_services(&self) -> Option<&DomainServices> {
        self.domain_services.as_ref()
    }

    /// Go `BindAnalyzeStatsHandle`: supplies a handle for one ANALYZE
    /// statement on a session without a domain; `None` ends the binding.
    pub(crate) fn bind_analyze_stats_handle(&mut self, handle: Option<AnalyzeStatsHandle>) {
        self.bound_analyze_stats_handle = handle;
    }

    /// Go `GetAnalyzeStatsHandle`: the stats handle that ANALYZE uses in the
    /// session: the one of the session's domain, or the one bound to the
    /// session when it has no domain.
    #[must_use]
    pub fn analyze_stats_handle(&self) -> Option<&AnalyzeStatsHandle> {
        self.domain_services
            .as_ref()
            .map(|services| &services.analyze)
            .or(self.bound_analyze_stats_handle.as_ref())
    }
}

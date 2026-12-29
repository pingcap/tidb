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

//! The domain's pooled internal session as Go's `pkg/dxf/autoanalyze` uses
//! it, and the dispatcher the domain gets at its bootstrap.

use std::sync::{Arc, Weak};

use tidb_executor::analyze::exec::AnalyzeExec as _;
use tidb_sqlexec::SqlExecError;
use tidb_stats_handle_autoanalyze_exec::DispatchingSession;

use super::sessions::ClusterStatsSessionContext;
use super::{stats_session_error, Domain};

/// Go `waitingProcess`, and what the dispatcher takes from the session's
/// `sessionctx.Context`.
impl DispatchingSession for ClusterStatsSessionContext {
    fn stats_session(&self) -> &dyn tidb_stats_handle_util::StatsSessionContext {
        self
    }

    fn table_names(&self, db_id: i64, table_id: i64) -> Option<(String, String)> {
        self.with_session(|session| {
            let catalog = session.session.shared_catalog();
            let catalog = catalog.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(db) = catalog.schema_by_id(db_id) else { return Ok(None) };
            let Some(table) = catalog.table_info_by_id(table_id) else { return Ok(None) };
            let names = (db.read().name.original().to_owned(), table.read().name.original().to_owned());
            Ok(Some(names))
        })
        .ok()
        .flatten()
    }

    fn track_proc(&self) -> Result<Arc<dyn tidb_sqlexec::TrackProc>, SqlExecError> {
        self.with_session(|session| {
            let process = session
                .session
                .system_process()
                .ok_or_else(|| stats_session_error("system session has no process owner"))?;
            Ok(Arc::new(process) as Arc<dyn tidb_sqlexec::TrackProc>)
        })
    }

    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        tidb_dxf_storage::SessionContext::sql_killer(self)
    }

    fn store_keyspace(&self) -> String {
        tidb_dxf_storage::SessionContext::store_keyspace(self)
    }

    fn flush_table_stats_delta_for_analyze(&self, db: &str, table: &str) -> Result<(), SqlExecError> {
        self.with_session(|session| {
            let analyze = Arc::clone(&session.analyze_stats_handle().exec);
            let service = analyze(&session.session);
            session.session.flush_table_stats_delta_for_analyze(db, table, service.as_ref()).map_err(Into::into)
        })
    }

    fn forget_last_statement(&self) {
        let _ = self.with_session(|session| {
            session.session.forget_last_statement();
            Ok(())
        });
    }

    fn show_as_running(&self, sql: &str) -> Box<dyn FnOnce() + '_> {
        let shown = self.with_session(|session| Ok(session.session.show_as_running(sql)));
        Box::new(move || drop(shown))
    }
}

/// Go's stats handle as the dispatcher's `StatsCacheLoader`.
struct DomainStatsCache(Weak<Domain>);

impl tidb_stats_handle_types::stats_cache::StatsCacheLoader for DomainStatsCache {
    fn update(&self, physical_ids: &[i64]) -> Result<(), SqlExecError> {
        let domain = self.0.upgrade().ok_or_else(|| stats_session_error("the node's domain is closed"))?;
        super::node_services(&domain)
            .analyze()
            .update_stats_cache(
                physical_ids.to_vec(),
                &[],
                &tidb_domain_core::sys_session::StatsPool { session_pool: Some(&domain.advanced_sys_session_pool()) },
            )
            .map_err(Into::into)
    }
}

/// Go `domain.GetDomain`: the domain of a session of the DXF task table.
fn get_domain(sctx: &dyn tidb_dxf_storage::SessionContext) -> Option<Arc<Domain>> {
    let sctx: &dyn std::any::Any = sctx;
    let sctx = sctx.downcast_ref::<ClusterStatsSessionContext>()?;
    sctx.with_session(|session| Ok(session.node.cross_ks_store.is_none().then(|| Arc::clone(session.node.domain()))))
        .ok()
        .flatten()
}

/// A DXF session as the statistics handle uses it.
fn stats_session(
    sctx: Arc<dyn tidb_dxf_storage::SessionContext>,
) -> Option<Arc<dyn tidb_domain_core::sys_session::DomainSysSession>> {
    let sctx: Arc<dyn std::any::Any + Send + Sync> = sctx;
    Some(sctx.downcast::<ClusterStatsSessionContext>().ok()?)
}

/// The session tier's half of `pkg/dxf/autoanalyze`.
pub(super) const SESSIONS: tidb_dxf_autoanalyze::Sessions =
    tidb_dxf_autoanalyze::Sessions { get_domain, stats_session };

/// Go `bootstrapSessionImpl`'s `dxfautoanalyze.Register()` and the
/// `Domain.SetAutoAnalyzeDispatcher` of the session's domain map.
pub(crate) fn install_auto_analyze_dispatcher(domain: &Arc<Domain>) {
    tidb_dxf_autoanalyze::register(SESSIONS);
    let stopped = Arc::downgrade(domain);
    domain.set_auto_analyze_dispatcher(Arc::new(tidb_dxf_autoanalyze::new_dispatcher(
        Arc::new(DomainStatsCache(Arc::downgrade(domain))),
        Arc::new(domain.auto_analyze_proc_id_generator()),
        domain.sys_proc_tracker(),
        // A domain that is gone was closed by a shutdown.
        Arc::new(move || stopped.upgrade().is_none_or(|domain| domain.auto_analyze_stopped())),
    )));
}

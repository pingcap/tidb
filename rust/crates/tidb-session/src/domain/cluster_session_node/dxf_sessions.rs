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

//! The domain's pooled internal session as Go's `pkg/dxf/framework/storage`
//! reaches it through `sessionctx.Context`.

use tidb_dxf_storage::{Result, StorageError};
use tidb_vardef::tidb_vars::{TIDB_MEM_QUOTA_QUERY, TIDB_TXN_ENTRY_SIZE_LIMIT};

use super::sessions::ClusterStatsSessionContext;
use super::ttl_sessions::{read_global, read_system};

impl tidb_dxf_storage::SessionContext for ClusterStatsSessionContext {
    fn commit_txn(&self, _context: &dyn tidb_sqlexec::ExecutionContext) -> Result<()> {
        tidb_domain_core::sys_session::DomainSysSession::commit_txn(self).map_err(StorageError::Other)
    }

    fn txn_entry_size_limit(&self) -> u64 {
        read_system(&self.state, TIDB_TXN_ENTRY_SIZE_LIMIT).ok().and_then(|value| value.parse().ok()).unwrap_or(0)
    }

    fn set_txn_entry_size_limit(&self, limit: u64) {
        self.set_var(TIDB_TXN_ENTRY_SIZE_LIMIT, limit.to_string());
    }

    /// Go `vardef.TxnEntrySizeLimit`, which the global variable's `SetGlobal`
    /// stores.
    fn global_txn_entry_size_limit(&self) -> u64 {
        read_global(&self.state, TIDB_TXN_ENTRY_SIZE_LIMIT).ok().and_then(|value| value.parse().ok()).unwrap_or(0)
    }

    fn affected_rows(&self) -> u64 {
        tidb_stats_handle_util::StatsSessionContext::affected_rows(self)
    }

    fn mem_quota_query(&self) -> i64 {
        read_system(&self.state, TIDB_MEM_QUOTA_QUERY)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_MEM_QUOTA_QUERY)
    }

    fn sql_killer(&self) -> std::sync::Arc<tidb_sqlkiller::SqlKiller> {
        self.with_session(|session| Ok(session.session.sql_killer())).expect("a pooled system session is open")
    }

    /// Go `session.GetStore().GetKeyspace`: the opened store owns the identity.
    fn store_keyspace(&self) -> String {
        self.with_session(|session| Ok(session.node.cross_ks_store.as_ref().map_or_else(||session.node.domain().store_keyspace().to_owned(), |store|store.keyspace.clone())))
            .expect("a pooled system session is open")
    }

    fn get_store(&self) -> std::sync::Arc<dyn tidb_meta::MetaStore> {
        self.with_session(|session| Ok(session.node.cross_ks_store.as_ref().map_or_else(||session.node.domain().meta_store.get().expect("the opened store has a metadata transaction adapter").clone(),|store|store.meta_store.clone())))
            .expect("a pooled system session is open")
    }

    fn sql_server(&self) -> std::sync::Arc<dyn tidb_domain_sqlsvrapi::Server<dyn tidb_dxf_storage::SessionContext>> {
        let domain = self
            .with_session(|session| Ok(std::sync::Arc::clone(session.node.domain())))
            .expect("a pooled system session is open");
        std::sync::Arc::new(tidb_domain_core::domain::sqlsvr::DomainSqlServer(domain))
    }

    fn alter_table_mode(&self, target: &tidb_model::AlterTableModeTarget) -> Result<()> {
        let vars = tidb_domain_core::sys_session::DomainSysSession::ddl_statement_context(self).map_err(StorageError::Other)?;
        let ddl = self
            .with_session(|session| Ok(std::sync::Arc::clone(&session.node.domain().ddl)))
            .map_err(|error| StorageError::Other(error.to_string()))?;
        ddl.alter_table_mode(target.target_mode, target.schema_id, target.table_id, &vars)
            .map(|_| ())
            .map_err(|error| StorageError::Other(error.message))
    }

    fn set_system_var(&self, name: &str, value: &str) -> Result<()> {
        self.with_session(|session| {
            session
                .session
                .set_internal_system_var(name, value.to_owned())
                .map_err(|error| tidb_domain_core::sys_session::stats_session_error(format!("{error:?}")))
        })
        .map_err(|error| StorageError::Other(error.to_string()))
    }
}

/// Go `executor.RunImportQuery` on a DXF worker's system session `sctx`: the
/// session tier's [`tidb_dxf_importinto::ImportQueryRunner`].
pub(crate) fn run_import_query_on_worker(
    ctx: &tidb_gocontext::Context,
    sctx: &dyn tidb_dxf_storage::SessionContext,
    query: &tidb_dxf_importinto::ImportQuery<'_>,
    output: &tidb_goruntime::chan::Sender<tidb_executor_importer::chunk_process::QueryChunk>,
) -> std::result::Result<(), tidb_dxf_importinto::Error> {
    let error = |e: String| -> tidb_dxf_importinto::Error { std::sync::Arc::new(tidb_terror::MysqlError::unknown(e)) };
    let any: &dyn std::any::Any = sctx;
    let sctx = any
        .downcast_ref::<ClusterStatsSessionContext>()
        .ok_or_else(|| error("the import query needs a system session of this node".to_owned()))?;
    let mut result = None;
    sctx.with_session(|conn| {
        result = Some(conn.session.run_import_query(ctx, query, output));
        Ok(())
    })
    .map_err(|e| error(e.to_string()))?;
    match result {
        Some(Ok(())) => Ok(()),
        Some(Err(e)) => Err(std::sync::Arc::new(e.to_mysql_error())),
        None => Err(error("the system session is closed".to_owned())),
    }
}

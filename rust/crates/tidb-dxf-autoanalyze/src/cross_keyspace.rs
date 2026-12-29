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

//! Go `cross_keyspace.go`: runs the statement of a task of another keyspace.

use std::sync::Arc;
use std::time::Duration;

use tidb_domain_core::domain::Domain;
use tidb_domain_core::sys_session::{
    with_analyze_stats_handle, with_snapshot_info_schema, AnalyzeHandleWithoutCache, DomainSysSession,
};
use tidb_dxf_storage::SessionContext;
use tidb_gocontext::Context;
use tidb_infoschema::cluster_catalog::{with_meta_reader, TableWithDB};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_infoschema_issyncer::real_tikv_catalog::TransactionMetaSnapshot;
use tidb_sqlexec::SqlExecError;
use tidb_syssession::{AdvancedSessionPool, SysSessionError};

use crate::proto::TaskMeta;
use crate::task_executor::{run_analyze, Sessions};

/// Go `runCrossKeyspace`.
///
/// # Errors
/// The table cannot be read from the task's keyspace, or its ANALYZE failed.
pub fn run_cross_keyspace(
    ctx: &Context,
    runtime: &dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>,
    sessions: Sessions,
    local_dom: &Arc<Domain>,
    meta: &TaskMeta,
) -> Result<(), SqlExecError> {
    const STMT_SESSION_POOL_SIZE: i64 = 1024;
    // Keep sessions configured for this statement out of the shared runtime
    // pool.
    let pool = Arc::new(AdvancedSessionPool::from_pool(
        STMT_SESSION_POOL_SIZE,
        runtime.sys_session_pool(),
        move |session| {
            (sessions.stats_session)(session)
                .ok_or_else(|| SysSessionError::new("the session of the runtime cannot run ANALYZE"))
        },
    ));
    let _close = ClosePool(&pool);
    let stats_handle = AnalyzeHandleWithoutCache {
        pool: Arc::clone(&pool),
        stats_lease: local_dom.stats_lease(),
        process_id: meta.process_id,
    };

    let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
    tidb_stats_handle_util::call_with_sctx(
        pool.as_ref(),
        |sctx| {
            let is = table_info_schema(runtime, sctx, meta.db_id, meta.table_id)?;
            // The session loads only system tables, so give it the schema of
            // the table. SnapshotTS stays 0, so the statement reads data as
            // ANALYZE on a TiDB node of the keyspace does.
            let _snapshot_info_schema = with_snapshot_info_schema(sctx, &is);
            let _restore = with_analyze_stats_handle(sctx, stats_handle);
            run_analyze(&ctx, sctx, local_dom, meta)
        },
        &[],
    )
}

/// Go `defer pool.Close()`.
struct ClosePool<'a>(&'a AdvancedSessionPool<dyn DomainSysSession>);

impl Drop for ClosePool<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Go `tableInfoSchema`.
fn table_info_schema(
    runtime: &dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>,
    sctx: &dyn DomainSysSession,
    db_id: i64,
    table_id: i64,
) -> Result<SessionExtendedInfoSchema, SqlExecError> {
    /// The client's bound of one read of the meta.
    const READ_TIMEOUT: Duration = Duration::from_secs(30);
    let mut txn = runtime.store().begin_read_only()?;
    let ts = txn.start_ts();
    let (db, table, schema_version) =
        with_meta_reader(&mut TransactionMetaSnapshot::new(txn.as_mut(), READ_TIMEOUT), |m| {
            // `table` also fails if the database does not exist.
            Ok((m.table(db_id, table_id)?, m.database(db_id)?, m.schema_version()?))
        })
        .map(|(table, db, schema_version)| (db, table, schema_version))?;
    txn.rollback()?;
    let (Some(db), Some(table)) = (db, table) else {
        return Err(format!("table {table_id} of database {db_id} doesn't exist").into());
    };
    Ok(sctx.build_info_schema_for_tables(schema_version, ts, vec![TableWithDB { db, table }])?)
}

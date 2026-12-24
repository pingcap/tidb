// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `Domain`'s session-pool factory for infoschema masking-policy loads.

use super::Domain;
use std::sync::{Arc, OnceLock, Weak};
use tidb_infoschema::masking_policy::{MaskingPolicySession, MaskingPolicySessionFactory};
use tidb_sqlexec::RestrictedSqlExecutor;
use tidb_terror::MysqlError;

struct Session(tidb_syssession::Session<dyn crate::sys_session::DomainSysSession>);

impl Drop for Session {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl MaskingPolicySession for Session {
    fn bind_snapshot(
        &self,
        ts: u64,
        schema: &tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Result<(), MysqlError> {
        self.0
            .with_session_context(|session| {
                session.bind_snapshot(ts, schema).map_err(tidb_syssession::SysSessionError::new)
            })
            .map_err(|error| MysqlError::unknown(error.to_string()))
    }

    /// Go `loadMaskingPoliciesWithTableIDs`'s ExecRestrictedSQL on its resource.
    fn exec_restricted_sql(
        &self,
        snapshot_ts: u64,
        sql: &str,
        ids: &[i64],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, MysqlError> {
        let context = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            "ddl",
        );
        let mut options: Vec<tidb_sqlexec::OptionFuncAlias> =
            vec![Arc::new(tidb_sqlexec::exec_option_use_cur_session)];
        if snapshot_ts > 0 {
            options.push(tidb_sqlexec::exec_option_with_snapshot(snapshot_ts));
        }
        let args: Vec<_> = ids
            .iter()
            .copied()
            .map(tidb_sqlescape::SqlArg::Signed)
            .collect();
        self.0
            .exec_restricted_sql(&context, &options, sql, &args)
            .map(|(rows, _)| rows)
            .map_err(|error| {
                let error = crate::sys_session::stats_session_sql_error(error);
                MysqlError::from_parts(error.code, error.state, error.message)
                    .with_identity_opt(error.identity)
            })
    }
}

/// Go `getSessionFactoryInternal`: acquire the domain's internal resource.
pub(super) fn session_factory(domain: Arc<OnceLock<Weak<Domain>>>) -> MaskingPolicySessionFactory {
    Arc::new(move || {
        let domain = domain
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| MysqlError::unknown("cluster session factory is stopped"))?;
        let session = domain
            .advanced_sys_session_pool()
            .get()
            .map_err(|err| MysqlError::unknown(err.to_string()))?;
        Ok(Box::new(Session(session)))
    })
}

/// Go `Loader.preloadMaskingPolicies`: warms the candidate schema before it is
/// published. A failure is retried by policy access and must not stop the
/// schema load. Go's budget is `min(1s, schemaLease/4)`; the schema builder has
/// no lease, so it takes the production cap.
///
/// Go cancels the load's SQL at the end of the budget. Internal SQL here has no
/// cancellation, so the load runs beside this wait and, when late, still serves
/// the published schema.
pub(super) fn preload_masking_policies(schema: &tidb_infoschema::SessionExtendedInfoSchema) {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/issyncer/skipLoadMaskingPolicies").is_some() {
        return;
    }
    if schema.masking_policies_loaded() || !schema.table_exists("mysql", "tidb_masking_policy") {
        return;
    }
    let (done, loaded) = tidb_goruntime::chan::bounded(1);
    let schema = schema.clone();
    tidb_goruntime::go::spawn(move || {
        if let Err(error) = schema.preload_masking_policies(&tidb_gocontext::Context::background()) {
            tidb_logutil::bg_logger().warn("failed to preload masking policies", &[tidb_logutil::zap_error(&error)]);
        }
        let _ = done.send(());
    });
    let budget = tidb_goruntime::chan::after(std::time::Duration::from_secs(1));
    tidb_goruntime::select! {
        recv(loaded) -> _ => {}
        recv(budget) -> _ => tidb_logutil::bg_logger().warn(
            "failed to preload masking policies",
            &[tidb_log::Field::new("error", tidb_log::Value::Str("context deadline exceeded".to_owned()))],
        ),
    }
}

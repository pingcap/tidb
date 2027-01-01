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


//! Go `pkg/bindinfo/binding_handle.go`: the node's one handle on the global
//! bindings of `mysql.bind_info`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tidb_ast::Stmt;
use tidb_driver_error::DriverError;
use tidb_variable::statusvar::Statistics;
use tidb_variable::SessionVars;

use crate::binding_cache::BindingCacheUpdater;

/// Go `pkg/bindinfo.Lease`, in nanoseconds: "influences the duration of
/// loading bind info and handling invalid bind".
static LEASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(3_000_000_000);

/// Go `pkg/bindinfo.Lease`.
#[must_use]
pub fn lease() -> Duration {
    Duration::from_nanos(LEASE.load(std::sync::atomic::Ordering::Relaxed))
}

/// Go `main`'s `bindinfo.Lease = parseDuration(cfg.Performance.BindInfoLease)`.
pub fn set_lease(lease: Duration) {
    LEASE.store(u64::try_from(lease.as_nanos()).unwrap_or(u64::MAX), std::sync::atomic::Ordering::Relaxed);
}

/// Go `OwnerKey`: "the bindinfo owner path that is saved to etcd".
pub const OWNER_KEY: &str = "/tidb/bindinfo/owner";
/// Go `Prompt`: "the prompt for bindinfo owner manager".
pub const PROMPT: &str = "bindinfo";
/// Go `BuiltinPseudoSQL4BindLock`: "used to simulate LOCK TABLE for
/// mysql.bind_info".
pub const BUILTIN_PSEUDO_SQL_4_BIND_LOCK: &str = "builtin_pseudo_sql_for_bind_lock";
/// Go `LockBindInfoSQL`: "simulates LOCK TABLE by updating a same row in each
/// pessimistic transaction".
pub const LOCK_BIND_INFO_SQL: &str =
    "UPDATE mysql.bind_info SET source= 'builtin' WHERE original_sql= 'builtin_pseudo_sql_for_bind_lock'";

/// A pooled system session as this package uses Go's `sessionctx.Context`,
/// with the planner's hooks (`CalculatePlanDigest`,
/// `RecordRelevantOptVarsAndFixes`, `GenBriefPlanWithSCtx`), which Go's
/// planner stores into this package.
pub trait BindingSessionContext: tidb_syssession::SessionContext {
    /// Go `RecordRelevantOptVarsAndFixes`: the optimizer variables and fixes
    /// the statement's optimization consults, sorted.
    ///
    /// # Errors
    ///
    /// The statement does not plan.
    fn record_relevant_opt_vars_and_fixes(&self, stmt: &Stmt) -> Result<(Vec<String>, Vec<u64>), DriverError>;
    /// Go `GenBriefPlanWithSCtx`: the plan's digest, the hints that reproduce
    /// it, and its `EXPLAIN FORMAT='brief'` rows.
    ///
    /// # Errors
    ///
    /// The statement does not plan.
    fn gen_brief_plan_with_sctx(&self, stmt: &Stmt) -> Result<(String, String, Vec<Vec<String>>), DriverError>;
    /// Go `CalculatePlanDigest`.
    ///
    /// # Errors
    ///
    /// The statement does not plan.
    fn calculate_plan_digest(&self, stmt: &Stmt) -> Result<String, DriverError>;
    /// Go `GetLatestInfoSchema().TableInfoByName(schema, table)`.
    fn table_info_by_name(&self, schema: &str, table: &str) -> Option<tidb_model::GoShared<tidb_model::TableInfo>>;
    /// Go `StmtCtx.GetExecDetails().ScanDetail.ProcessedKeys` of the last
    /// statement.
    fn processed_keys(&self) -> u64;
}

/// Go's `sPool util.DestroyableSessionPool`.
pub type BindingSessionPool = dyn tidb_syssession::SessionPool<dyn BindingSessionContext>;

/// Go `BindingHandle`: "used to handle all sql bind operations": the cache
/// and its updater, the operator (`binding_operator.rs`) and the plan
/// evolution (`binding_auto.rs`).
pub struct BindingHandle {
    updater: BindingCacheUpdater,
}

impl BindingHandle {
    /// Go `NewBindingHandle`; the domain registers its statistics, which it
    /// unregisters when it closes.
    #[must_use]
    pub fn new(s_pool: Arc<BindingSessionPool>) -> Self {
        Self { updater: BindingCacheUpdater::new(s_pool) }
    }
}

impl std::ops::Deref for BindingHandle {
    type Target = BindingCacheUpdater;

    fn deref(&self) -> &BindingCacheUpdater {
        &self.updater
    }
}

impl Statistics for BindingHandle {
    fn get_scope(&self, _status: &str) -> u8 {
        tidb_variable::sysvar::SCOPE_SESSION
    }

    fn stats(&self, _vars: Option<&SessionVars>) -> Result<BTreeMap<String, String>, String> {
        let last_update_time = Some(self.last_update_time())
            .filter(|time| !time.is_empty())
            .unwrap_or_else(|| "0000-00-00 00:00:00".to_owned());
        Ok(BTreeMap::from([("last_plan_binding_update_time".to_owned(), last_update_time)]))
    }
}

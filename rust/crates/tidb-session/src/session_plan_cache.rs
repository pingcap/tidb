// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Session physical cache lifetime and Go's ADMIN FLUSH PLAN_CACHE policy.

use tidb_executor::compiler::PreparedAstCompile;
use crate::{DriverError, Session};
use tidb_ast::StatementScope;

impl Session {
    /// Installs the hosting domain's statistics handle (Go
    /// `domain.GetDomain(sctx).StatsHandle()`).
    pub fn set_stats_handle(&mut self, handle: std::sync::Arc<tidb_stats_handle::StatsHandle>) {
        self.catalog.set_stats_handle(std::sync::Arc::clone(&handle));
        self.stats_handle = handle;
    }

    /// The statistics handle this session plans from.
    #[must_use]
    pub fn stats_handle(&self) -> std::sync::Arc<tidb_stats_handle::StatsHandle> {
        std::sync::Arc::clone(&self.stats_handle)
    }

    /// Installs the hosting domain's plan-cache invalidation owner. It must
    /// outlive individual catalog images and be shared by all its sessions.
    pub fn set_plan_cache_invalidation(
        &mut self,
        owner: std::sync::Arc<tidb_executor::PlanCacheInvalidation>,
    ) {
        self.plan_cache_rebuild.clear();
        self.plan_cache_invalidation = owner;
    }

    /// Install the hosting cluster's persisted InfoSchema version on the
    /// shared instance key; locally rebuilt catalog image IDs remain local.
    pub fn set_plan_cache_schema_version(&self, version: u64) {
        self.plan_cache_rebuild
            .set_instance_schema_version(version);
    }

    /// Close a binary-protocol prepared definition under the same policy as
    /// SQL DEALLOCATE. The caller releases the definition after this call.
    pub fn close_prepared(&self, prepared: &crate::PreparedAst) {
        self.release_prepared_plan(prepared.plan_cache_stmt().map(std::sync::Arc::as_ref));
    }

    pub(crate) fn release_prepared_plan(&self, plan: Option<&tidb_executor::PlanCacheStmt>) {
        let Some(plan) = plan else {
            return;
        };
        if !self.vars.enable_prepared_plan_cache()
            || self.session_bool("tidb_ignore_prepared_cache_close_stmt", false)
        {
            return;
        }
        self.configure_session_plan_cache();
        let Some(environment) = self.prepared_plan_cache_environment_for_binding(None) else {
            return;
        };
        let Ok(catalog) = self.lock_catalog() else {
            return;
        };
        plan.discard_cached_plan(&self.plan_cache_rebuild, &catalog, &environment);
    }

    pub(crate) fn configure_session_plan_cache(&self) {
        if !self.vars.enable_prepared_plan_cache()
            && !self.session_bool("tidb_enable_non_prepared_plan_cache", false)
        {
            return;
        }
        // Typed once per GLOBAL publication, not read by name per statement.
        let enabled = self.vars.enable_instance_plan_cache();
        self.plan_cache_rebuild
            .select_instance(&self.plan_cache_invalidation, enabled);
        let epoch = self.plan_cache_invalidation.epoch();
        // Go's typed globals (`vardef.EnablePreparedPlanCacheMemoryMonitor`,
        // `vardef.PreparedPlanCacheMemoryGuardRatio`).
        let monitor = self.vars.prepared_plan_cache_memory_monitor();
        let guard = self.vars.prepared_plan_cache_memory_guard_ratio();
        self.plan_cache_rebuild.configure(
            self.session_plan_cache_capacity(),
            monitor,
            epoch,
            guard,
        );
    }

    pub(crate) fn execute_admin_flush_plan_cache(
        &mut self,
        scope: StatementScope,
    ) -> Result<(), DriverError> {
        if scope == StatementScope::Global {
            return Err(DriverError::unsupported(
                "Do not support the 'admin flush global scope.'",
            ));
        }
        if !self.vars.enable_prepared_plan_cache() {
            self.append_routed_warning(
                1105,
                "The plan cache is disable. So there no need to flush the plan cache".to_owned(),
            );
            return Ok(());
        }
        self.configure_session_plan_cache();
        self.plan_cache_rebuild.clear();
        if scope == StatementScope::Instance {
            self.plan_cache_invalidation.expire();
        }
        Ok(())
    }

    /// Go `PrepareDedupCacheKey` of `sql` under this session: everything that
    /// parsing, name resolution and cacheability depend on.
    pub(crate) fn prepare_dedup_cache_key(&self, sql: &str) -> Vec<u8> {
        let charset_info = self.vars.charset_info();
        let (charset, collation) = &*charset_info;
        let client_charset = self.vars.system_value("character_set_client").unwrap_or_default();
        let mut key = Vec::new();
        for part in [sql, charset, collation, self.vars.current_db.as_str(), &client_charset] {
            key.extend_from_slice(part.as_bytes());
            key.push(0);
        }
        key.extend_from_slice(&self.vars.sql_mode().0.to_le_bytes());
        key
    }

    /// Go `GetPrepareStmtDedupCache`.
    pub(crate) fn get_prepare_stmt_dedup_cache(
        &mut self,
        key: &[u8],
    ) -> Option<&crate::domain::session_api::PreparedGeneral> {
        self.prepare_stmt_dedup_cache.as_mut()?.get(key)
    }

    /// Go `SetPrepareStmtDedupCache`: the cache takes its capacity from
    /// `tidb_session_plan_cache_size` when its first entry makes it.
    pub(crate) fn set_prepare_stmt_dedup_cache(
        &mut self,
        key: Vec<u8>,
        prepared: crate::domain::session_api::PreparedGeneral,
    ) {
        let capacity = self.session_plan_cache_capacity();
        self.prepare_stmt_dedup_cache
            .get_or_insert_with(|| tidb_kvcache::SimpleLruCache::new(capacity))
            .put(key, prepared);
    }

    pub(crate) fn session_plan_cache_capacity(&self) -> usize {
        // Go's capacity comes from the unified `tidb_session_plan_cache_size`
        // ONLY (`session.go:2927`, `NewSimpleLRUCache(uint(s.SessionPlanCacheSize))`).
        // The deprecated `tidb_non_prepared_plan_cache_size` writes an orphan
        // field plus warning 1287 and has no readers — the Rust funnel reads
        // nothing it wouldn't. The `unwrap_or(100)` is the defensive default
        // matching `DefTiDBSessionPlanCacheSize`.
        // Go's typed `SessionVars.SessionPlanCacheSize`: parsed once per
        // variable-table generation (a SET moves the generation).
        let generation = self.vars.generation();
        if let Some(capacity) = self.plan_cache_rebuild.capacity_at(generation) {
            return capacity;
        }
        let capacity = self
            .vars
            .system_value("tidb_session_plan_cache_size")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(100);
        self.plan_cache_rebuild.remember_capacity(generation, capacity);
        capacity
    }

    /// Reads one session boolean, falling back to `default` when the variable
    /// is unreadable -- a probe must never turn a variable-table problem into
    /// a statement error.
    pub(crate) fn session_bool(&self, name: &str, default: bool) -> bool {
        self.vars.system_bool(name, default)
    }
}

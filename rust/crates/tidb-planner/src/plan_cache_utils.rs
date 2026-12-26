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

//! Go `pkg/planner/core/plan_cache_utils.go`'s key side of the plan cache:
//! what `planCacheStmtProcessor` records of a prepared statement
//! ([`PlanCacheStmtInfo`]), the session facts `NewPlanCacheKey` keys an
//! entry by ([`PreparedPlanCacheEnvironment`]), and the statistics version
//! hash (`getLatestVersionFromStatsTable`).

/// Go `getLatestVersionFromStatsTable` (`logical_plan_builder.go`), the
/// plan-cache key's statistics version for one table: zero for any table
/// `GetStatsTable` answers with a pseudo table by rule 2, otherwise the
/// largest `LastUpdateVersion` among the cached column and index objects.
///
/// It is NOT the `stats_meta` version: a stats-delta flush moves that, and Go
/// keeps the cached plan across it.
#[must_use]
pub fn get_latest_version_from_stats_table(
    handle: &tidb_stats_handle::StatsHandle,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    table_id: i64,
    opt_objective_determinate: bool,
) -> u64 {
    // Read in place: every execute of a cached plan checks this.
    handle
        .with_table_statistics(table_id, || catalog.statistics_schema(table_id), |statistics| {
            handle.latest_version_of(table_id, opt_objective_determinate, statistics, |statistics| {
                latest_version_of(statistics, opt_objective_determinate)
            })
        })
        .unwrap_or(0)
}

fn latest_version_of(statistics: &tidb_stats::Table, opt_objective_determinate: bool) -> u64 {
    let realtime_row_count = if opt_objective_determinate {
        statistics.hist_coll.analyze_row_count().max(0.0) as i64
    } else {
        statistics.hist_coll.realtime_count
    };
    if realtime_row_count == 0 {
        return 0;
    }
    let mut version = 0;
    statistics.hist_coll.for_each_column(|_, column| {
        version = version.max(column.histogram.last_update_version);
        false
    });
    statistics.hist_coll.for_each_index(|_, index| {
        version = version.max(index.histogram.last_update_version);
        false
    });
    version
}

/// Go `PlanCacheStmt.limits` and `hasSubquery`, as `planCacheStmtProcessor`
/// records them at PREPARE: whether the statement has any LIMIT and any
/// subquery expression. `NewPlanCacheKey` refuses the cache at each EXECUTE
/// while the matching switch is off.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanCacheStmtInfo {
    /// Go `PlanCacheStmt.limits` is non-empty.
    pub has_limit: bool,
    /// Go `PlanCacheStmt.hasSubquery`.
    pub has_subquery: bool,
}

impl PlanCacheStmtInfo {
    /// What Go's `GeneratePlanCacheStmtWithAST` visitor records about `stmt`.
    pub fn of(stmt: &tidb_ast::Stmt) -> Self {
        struct Processor(PlanCacheStmtInfo);

        impl tidb_ast::VisitorRef for Processor {
            fn enter(&mut self, node: &dyn std::any::Any) -> bool {
                if node.is::<tidb_ast::Limit>() {
                    self.0.has_limit = true;
                } else if let Some(expr) = node.downcast_ref::<tidb_ast::Expr>() {
                    if matches!(
                        expr,
                        tidb_ast::Expr::Subquery(_)
                            | tidb_ast::Expr::Exists { .. }
                            | tidb_ast::Expr::InSubquery { .. }
                            | tidb_ast::Expr::CompareSubquery { .. }
                    ) {
                        self.0.has_subquery = true;
                    }
                }
                false
            }

            fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
                true
            }
        }

        
        let mut processor = Processor(Self::default());
        tidb_ast::Visitable::accept_ref(stmt, &mut processor);
        processor.0
    }
}

/// The statistics handle a plan-cache environment reads versions from. It is
/// the source of a key component, not part of the key, so every handle
/// compares equal and hashes to nothing.
#[derive(Clone, Debug, Default)]
struct StatsHandleRef(std::sync::Arc<tidb_stats_handle::StatsHandle>);

impl PartialEq for StatsHandleRef {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for StatsHandleRef {}

impl std::hash::Hash for StatsHandleRef {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

/// Session facts in Go's prepared-plan cache key that can change physical
/// planning without changing the statement, schema, or parameter types.
#[derive(Debug)]
struct CachedEnvHash(std::sync::atomic::AtomicU64);

impl CachedEnvHash {
    const fn empty() -> Self {
        Self(std::sync::atomic::AtomicU64::new(0))
    }

    fn load(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn store(&self, val: u64) {
        self.0.store(val, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Default for CachedEnvHash {
    fn default() -> Self {
        Self::empty()
    }
}

impl Clone for CachedEnvHash {
    fn clone(&self) -> Self {
        Self(std::sync::atomic::AtomicU64::new(self.load()))
    }
}

impl PartialEq for CachedEnvHash {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for CachedEnvHash {}

/// The session state Go's `NewPlanCacheKey` hashes into a prepared plan's key.
#[derive(Clone, Debug, Eq)]
pub struct PreparedPlanCacheEnvironment {
    cached_hash: CachedEnvHash,
    sql_mode: tidb_mysql::SqlMode,
    user_identity: String,
    /// The statement's statistics handle, which the plan-cache key's
    /// `statsVerHash` reads table versions from.
    stats_handle: StatsHandleRef,
    /// Go's `EnableNoBackslashEscapesInLike` plan-cache key bit. The
    /// statement's implicit LIKE escape changes both the rewritten expression
    /// and any index range derived from it, so plans built under different
    /// values must never share a cache entry.
    enable_no_backslash_escapes_in_like: bool,
    foreign_key_checks: bool,
    /// Go `NewPlanCacheKey`'s `EnableAlternativeLogicalPlans` bit
    /// (62c036ff635): alternative logical plan rounds can replace the plan.
    enable_alternative_logical_plans: bool,
    /// Go `vars.MaxKeysRead > 0`: the limit turns index lookup push-down off
    /// when the plan is built.
    limits_keys_read: bool,
    /// Go `GetEnableSkipScan()`.
    enable_skip_scan: bool,
    time_zone: String,
    pushdown_blacklist_generation: u64,
    connection_charset: String,
    connection_collation: String,
    partition_prune_mode: String,
    isolation_read_engines: String,
    sql_select_limit: String,
    in_transaction: bool,
    in_restricted_sql: bool,
    restricted_read_only: bool,
    super_read_only: bool,
    pessimistic_transaction: bool,
    /// Go `NewPlanCacheKey` includes SharedLockPromotion.
    shared_lock_promotion: bool,
    /// Go `vars.IsIsolation(ast.RepeatableRead)`, under which a read-only
    /// statement keys its entry by its tables' revisions (40c5806c3f6).
    repeatable_read: bool,
    autocommit: bool,
    invalidate_on_fresh_stats: bool,
    binding_sql: String,
    skip_stats_on_binding: bool,
    plan_cache_max_plan_size: u64,
    enable_generated_columns: bool,
    /// Go `EnablePlanCacheForParamLimit` (`tidb_enable_plan_cache_for_param_limit`).
    enable_param_limit: bool,
    /// Go `EnablePlanCacheForSubquery` (`tidb_enable_plan_cache_for_subquery`).
    enable_subquery: bool,
    /// `tidb_opt_objective = 'determinate'`, read only by the statistics
    /// version hash.
    stats_hash_objective: StatsHashObjective,
}

/// Go's `NewPlanCacheKey` reads `tidb_opt_objective` only inside
/// `getLatestVersionFromStatsTable`; the variable never keys an entry by
/// itself, so two environments that differ only here are the same key.
#[derive(Clone, Copy, Debug, Default)]
struct StatsHashObjective {
    determinate: bool,
}

impl PartialEq for StatsHashObjective {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for StatsHashObjective {}

impl std::hash::Hash for StatsHashObjective {
    fn hash<H: std::hash::Hasher>(&self, _state: &mut H) {}
}

impl PreparedPlanCacheEnvironment {
    fn compute_hash_u64(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        // Exhaustive destructuring guarantees any new field is hashed.
        let Self {
            cached_hash: _,
            sql_mode,
            user_identity,
            stats_handle,
            enable_no_backslash_escapes_in_like,
            foreign_key_checks,
            enable_alternative_logical_plans,
            limits_keys_read,
            enable_skip_scan,
            time_zone,
            pushdown_blacklist_generation,
            connection_charset,
            connection_collation,
            partition_prune_mode,
            isolation_read_engines,
            sql_select_limit,
            in_transaction,
            in_restricted_sql,
            restricted_read_only,
            super_read_only,
            pessimistic_transaction,
            shared_lock_promotion,
            repeatable_read,
            autocommit,
            invalidate_on_fresh_stats,
            binding_sql,
            skip_stats_on_binding,
            plan_cache_max_plan_size,
            enable_generated_columns,
            enable_param_limit,
            enable_subquery,
            stats_hash_objective,
        } = self;
        let mut h = std::collections::hash_map::DefaultHasher::new();
        sql_mode.hash(&mut h);
        user_identity.hash(&mut h);
        stats_handle.hash(&mut h);
        enable_no_backslash_escapes_in_like.hash(&mut h);
        foreign_key_checks.hash(&mut h);
        enable_alternative_logical_plans.hash(&mut h);
        limits_keys_read.hash(&mut h);
        enable_skip_scan.hash(&mut h);
        time_zone.hash(&mut h);
        pushdown_blacklist_generation.hash(&mut h);
        connection_charset.hash(&mut h);
        connection_collation.hash(&mut h);
        partition_prune_mode.hash(&mut h);
        isolation_read_engines.hash(&mut h);
        sql_select_limit.hash(&mut h);
        in_transaction.hash(&mut h);
        in_restricted_sql.hash(&mut h);
        restricted_read_only.hash(&mut h);
        super_read_only.hash(&mut h);
        pessimistic_transaction.hash(&mut h);
        shared_lock_promotion.hash(&mut h);
        repeatable_read.hash(&mut h);
        autocommit.hash(&mut h);
        invalidate_on_fresh_stats.hash(&mut h);
        binding_sql.hash(&mut h);
        skip_stats_on_binding.hash(&mut h);
        plan_cache_max_plan_size.hash(&mut h);
        enable_generated_columns.hash(&mut h);
        enable_param_limit.hash(&mut h);
        enable_subquery.hash(&mut h);
        stats_hash_objective.hash(&mut h);
        h.finish() | 1
    }

    fn env_hash(&self) -> u64 {
        let cached = self.cached_hash.load();
        if cached != 0 {
            return cached;
        }
        let h = self.compute_hash_u64();
        self.cached_hash.store(h);
        h
    }
}

impl std::hash::Hash for PreparedPlanCacheEnvironment {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.env_hash().hash(state);
    }
}

impl PartialEq for PreparedPlanCacheEnvironment {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        if std::ptr::eq(self, other) {
            return true;
        }
        let ha = self.cached_hash.load();
        let hb = other.cached_hash.load();
        if ha != 0 && hb != 0 && ha != hb {
            return false;
        }
        let Self {
            cached_hash: _,
            sql_mode,
            user_identity,
            stats_handle,
            enable_no_backslash_escapes_in_like,
            foreign_key_checks,
            enable_alternative_logical_plans,
            limits_keys_read,
            enable_skip_scan,
            time_zone,
            pushdown_blacklist_generation,
            connection_charset,
            connection_collation,
            partition_prune_mode,
            isolation_read_engines,
            sql_select_limit,
            in_transaction,
            in_restricted_sql,
            restricted_read_only,
            super_read_only,
            pessimistic_transaction,
            shared_lock_promotion,
            repeatable_read,
            autocommit,
            invalidate_on_fresh_stats,
            binding_sql,
            skip_stats_on_binding,
            plan_cache_max_plan_size,
            enable_generated_columns,
            enable_param_limit,
            enable_subquery,
            stats_hash_objective,
        } = self;
        *sql_mode == other.sql_mode
            && *user_identity == other.user_identity
            && *stats_handle == other.stats_handle
            && *enable_no_backslash_escapes_in_like == other.enable_no_backslash_escapes_in_like
            && *foreign_key_checks == other.foreign_key_checks
            && *enable_alternative_logical_plans == other.enable_alternative_logical_plans
            && *limits_keys_read == other.limits_keys_read
            && *enable_skip_scan == other.enable_skip_scan
            && *time_zone == other.time_zone
            && *pushdown_blacklist_generation == other.pushdown_blacklist_generation
            && *connection_charset == other.connection_charset
            && *connection_collation == other.connection_collation
            && *partition_prune_mode == other.partition_prune_mode
            && *isolation_read_engines == other.isolation_read_engines
            && *sql_select_limit == other.sql_select_limit
            && *in_transaction == other.in_transaction
            && *in_restricted_sql == other.in_restricted_sql
            && *restricted_read_only == other.restricted_read_only
            && *super_read_only == other.super_read_only
            && *pessimistic_transaction == other.pessimistic_transaction
            && *shared_lock_promotion == other.shared_lock_promotion
            && *repeatable_read == other.repeatable_read
            && *autocommit == other.autocommit
            && *invalidate_on_fresh_stats == other.invalidate_on_fresh_stats
            && *binding_sql == other.binding_sql
            && *skip_stats_on_binding == other.skip_stats_on_binding
            && *plan_cache_max_plan_size == other.plan_cache_max_plan_size
            && *enable_generated_columns == other.enable_generated_columns
            && *enable_param_limit == other.enable_param_limit
            && *enable_subquery == other.enable_subquery
            && *stats_hash_objective == other.stats_hash_objective
    }
}

impl Default for PreparedPlanCacheEnvironment {
    fn default() -> Self {
        Self::new(tidb_mysql::SqlMode::default(), String::new(), 0)
    }
}

impl PreparedPlanCacheEnvironment {
    /// The environment's memory in bytes.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.user_identity.capacity()
            + self.time_zone.capacity()
            + self.connection_charset.capacity()
            + self.connection_collation.capacity()
            + self.partition_prune_mode.capacity()
            + self.isolation_read_engines.capacity()
            + self.sql_select_limit.capacity()
            + self.binding_sql.capacity()
    }

    /// The statement's statistics handle (Go `sctx.GetStatsHandle()`).
    #[must_use]
    pub fn with_stats_handle(
        mut self,
        handle: std::sync::Arc<tidb_stats_handle::StatsHandle>,
    ) -> Self {
        self.stats_handle = StatsHandleRef(handle);
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Go plan-cache key's authenticated user/host identity.
    pub fn with_user_identity(mut self, identity: String) -> Self {
        self.user_identity = identity;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Builds the non-schema portion of Go's plan-cache environment key.
    #[must_use]
    pub fn new(
        sql_mode: tidb_mysql::SqlMode,
        time_zone: String,
        pushdown_blacklist_generation: u64,
    ) -> Self {
        Self {
            cached_hash: CachedEnvHash::empty(),
            sql_mode,
            user_identity: String::new(),
            stats_handle: StatsHandleRef::default(),
            enable_no_backslash_escapes_in_like: true,
            foreign_key_checks: true,
            enable_alternative_logical_plans: tidb_vardef::defaults::DEF_OPT_ENABLE_ALTERNATIVE_LOGICAL_PLANS,
            limits_keys_read: false,
            enable_skip_scan: false,
            time_zone,
            pushdown_blacklist_generation,
            connection_charset: String::new(),
            connection_collation: String::new(),
            partition_prune_mode: String::new(),
            isolation_read_engines: String::new(),
            sql_select_limit: String::new(),
            in_transaction: false,
            in_restricted_sql: false,
            restricted_read_only: false,
            super_read_only: false,
            pessimistic_transaction: false,
            shared_lock_promotion: false,
            repeatable_read: false,
            autocommit: true,
            invalidate_on_fresh_stats: true,
            binding_sql: String::new(),
            skip_stats_on_binding: false,
            plan_cache_max_plan_size: tidb_vardef::defaults::DEF_TIDB_PLAN_CACHE_MAX_PLAN_SIZE
                as u64,
            enable_generated_columns: true,
            enable_param_limit: true,
            enable_subquery: true,
            stats_hash_objective: StatsHashObjective::default(),
        }
    }

    /// Go NewPlanCacheKey includes InRestrictedSQL, RestrictedReadOnly, and
    /// VarTiDBSuperReadOnly so plans built under different read-only states
    /// never share a cache entry.
    #[must_use]
    pub const fn with_read_only_mode(
        mut self,
        in_restricted_sql: bool,
        restricted_read_only: bool,
        super_read_only: bool,
    ) -> Self {
        self.in_restricted_sql = in_restricted_sql;
        self.restricted_read_only = restricted_read_only;
        self.super_read_only = super_read_only;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Go NewPlanCacheKey includes ForeignKeyChecks because it changes the
    /// FK policies retained in the DML root.
    #[must_use]
    pub const fn with_foreign_key_checks(mut self, enabled: bool) -> Self {
        self.foreign_key_checks = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Go NewPlanCacheKey includes EnableAlternativeLogicalPlans because
    /// alternative logical plan rounds can replace the plan.
    #[must_use]
    pub const fn with_enable_alternative_logical_plans(mut self, enabled: bool) -> Self {
        self.enable_alternative_logical_plans = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// The variables Go `NewPlanCacheKey` keys on because the plan's access
    /// paths depend on them.
    #[must_use]
    pub const fn with_access_path_switches(mut self, limits_keys_read: bool, enable_skip_scan: bool) -> Self {
        self.limits_keys_read = limits_keys_read;
        self.enable_skip_scan = enable_skip_scan;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Keeps DML lock plans scoped to the transaction mode that built them.
    #[must_use]
    pub const fn with_pessimistic_transaction(mut self, enabled: bool) -> Self {
        self.pessimistic_transaction = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Go `vars.IsIsolation(ast.RepeatableRead)` (40c5806c3f6).
    #[must_use]
    pub const fn with_repeatable_read(mut self, enabled: bool) -> Self {
        self.repeatable_read = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Whether the session reads at repeatable read (40c5806c3f6).
    #[must_use]
    pub const fn repeatable_read(&self) -> bool {
        self.repeatable_read
    }

    /// Go `NewPlanCacheKey`: promoted FOR SHARE plans cannot reuse no-op locks.
    #[must_use]
    pub const fn with_shared_lock_promotion(mut self, enabled: bool) -> Self {
        self.shared_lock_promotion = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Adds the session switch that controls the implicit LIKE escape under
    /// `NO_BACKSLASH_ESCAPES`, matching Go's `NewPlanCacheKey`.
    #[must_use]
    pub const fn with_no_backslash_escapes_in_like(mut self, enabled: bool) -> Self {
        self.enable_no_backslash_escapes_in_like = enabled;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Adds the session facts that Go's `NewPlanCacheKey` hashes because they
    /// can change access paths, partition expansion, expression semantics, or
    /// whether a UnionScan/transactional reader is required.
    #[must_use]
    pub fn with_session_state(
        mut self,
        connection_charset: String,
        connection_collation: String,
        partition_prune_mode: String,
        isolation_read_engines: String,
        sql_select_limit: String,
        in_transaction: bool,
        autocommit: bool,
        invalidate_on_fresh_stats: bool,
    ) -> Self {
        self.connection_charset = connection_charset;
        self.connection_collation = connection_collation;
        self.partition_prune_mode = partition_prune_mode;
        self.isolation_read_engines = isolation_read_engines;
        self.sql_select_limit = sql_select_limit;
        self.in_transaction = in_transaction;
        self.autocommit = autocommit;
        self.invalidate_on_fresh_stats = invalidate_on_fresh_stats;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Adds the two post-optimization admission inputs read by Go's
    /// `isPlanCacheable` / `isPhysicalPlanCacheable`.
    #[must_use]
    pub const fn with_cache_admission(
        mut self,
        plan_cache_max_plan_size: u64,
        enable_generated_columns: bool,
    ) -> Self {
        self.plan_cache_max_plan_size = plan_cache_max_plan_size;
        self.enable_generated_columns = enable_generated_columns;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Adds Go's matched `Binding.BindSQL` to the cache key. The stats-version
    /// component is omitted only when a binding matched and
    /// `tidb_plan_cache_skip_stats_on_binding` is enabled.
    #[must_use]
    pub fn with_binding_sql(mut self, binding_sql: Option<&str>, skip_stats: bool) -> Self {
        self.binding_sql = binding_sql.unwrap_or_default().to_owned();
        self.skip_stats_on_binding = !self.binding_sql.is_empty() && skip_stats;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Adds `tidb_opt_objective`, which Go's statistics version hash
    /// (`getLatestVersionFromStatsTable`) reads.
    #[must_use]
    pub const fn with_opt_objective_determinate(mut self, determinate: bool) -> Self {
        self.stats_hash_objective = StatsHashObjective { determinate };
        self
    }

    /// Adds the two switches Go's `NewPlanCacheKey` reads at every EXECUTE.
    #[must_use]
    pub const fn with_cache_switches(mut self, param_limit: bool, subquery: bool) -> Self {
        self.enable_param_limit = param_limit;
        self.enable_subquery = subquery;
        self.cached_hash = CachedEnvHash::empty();
        self
    }

    /// Go `NewPlanCacheKey`'s refusals: a statement with a subquery while
    /// `tidb_enable_plan_cache_for_subquery` is off, or with a LIMIT while
    /// `tidb_enable_plan_cache_for_param_limit` is off, neither reads nor
    /// fills the cache. `None` admits.
    pub const fn refusal(&self, info: PlanCacheStmtInfo) -> Option<&'static str> {
        if info.has_subquery && !self.enable_subquery {
            Some("the switch 'tidb_enable_plan_cache_for_subquery' is off")
        } else if info.has_limit && !self.enable_param_limit {
            Some("the switch 'tidb_enable_plan_cache_for_param_limit' is off")
        } else {
            None
        }
    }

    /// The cacheability checks' context for a statement of `parameter_count`
    /// parameters.
    pub const fn plan_cacheability(
        &self,
        parameter_count: usize,
    ) -> crate::plan_cache_rebuild::PlanCacheabilityContext {
        crate::plan_cache_rebuild::PlanCacheabilityContext {
            parameter_count,
            enable_generated_columns: self.enable_generated_columns,
            max_plan_size: self.plan_cache_max_plan_size,
        }
    }

    /// Whether the key includes the tables' statistics versions.
    pub const fn hashes_fresh_statistics(&self) -> bool {
        self.invalidate_on_fresh_stats && !self.skip_stats_on_binding
    }

    /// Go `NewPlanCacheKey`'s `statsVerHash`: the sum of every table's
    /// `getLatestVersionFromStatsTable(sctx, t.Meta(), t.Meta().ID)`, zero
    /// when the key omits statistics.
    #[must_use]
    pub fn stats_version_hash(
        &self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        table_ids: &[i64],
    ) -> u64 {
        if !self.hashes_fresh_statistics() {
            return 0;
        }
        table_ids.iter().fold(0u64, |hash, &table_id| {
            let version = get_latest_version_from_stats_table(
                &self.stats_handle.0,
                catalog,
                table_id,
                self.stats_hash_objective.determinate,
            );
            hash.wrapping_add(version)
        })
    }
}

/// Borrowed view over a [`PhysicalPlanCacheKey`] enabling allocation-free
/// plan-cache LRU lookups on hits while keeping `Hash`/`Eq` identical to the
/// owned key.
pub trait PhysicalPlanCacheKeyView {
    /// Statement database + SQL identity, shared with the prepared statement.
    fn statement(&self) -> &std::sync::Arc<str>;
    /// Go `SchemaMetaVersion`.
    fn schema_version(&self) -> u64;
    /// Go `statsVerHash`.
    fn stats_version_hash(&self) -> u64;
    /// Session environment key, shared with the session's memo.
    fn environment(&self) -> &std::sync::Arc<PreparedPlanCacheEnvironment>;
    /// Go `limitParams`.
    fn limit_values(&self) -> &[u64];
    /// Dirty table IDs in the active transaction.
    fn dirty_tables(&self) -> &[i64];
    /// Go `PlanCacheStmt.RelateVersion`.
    fn relate_version(&self) -> &[(i64, u64)];
    /// Go `PlanCacheStmt.snapshotVersion`.
    fn snapshot_version(&self) -> Option<&[(i64, u64)]>;
}

impl std::hash::Hash for dyn PhysicalPlanCacheKeyView + '_ {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.statement().hash(state);
        self.schema_version().hash(state);
        self.stats_version_hash().hash(state);
        self.environment().hash(state);
        self.limit_values().hash(state);
        self.dirty_tables().hash(state);
        self.relate_version().hash(state);
        self.snapshot_version().hash(state);
    }
}

impl PartialEq for dyn PhysicalPlanCacheKeyView + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        // A session's next lookup carries the very statement text and
        // environment its entry was keyed by, so their addresses answer.
        self.schema_version() == other.schema_version()
            && self.stats_version_hash() == other.stats_version_hash()
            && (std::sync::Arc::ptr_eq(self.statement(), other.statement())
                || self.statement() == other.statement())
            && self.limit_values() == other.limit_values()
            && self.dirty_tables() == other.dirty_tables()
            && self.relate_version() == other.relate_version()
            && self.snapshot_version() == other.snapshot_version()
            && self.environment() == other.environment()
    }
}

impl Eq for dyn PhysicalPlanCacheKeyView + '_ {}

/// Borrowed lookup key matching [`PhysicalPlanCacheKey`] without cloning
/// strings, vectors, or the environment on cache hits.
#[derive(Debug)]
pub struct PhysicalPlanCacheKeyRef<'a> {
    /// The database and statement text key.
    pub statement: &'a std::sync::Arc<str>,
    /// Go `SchemaMetaVersion`.
    pub schema_version: u64,
    /// Go `statsVerHash`.
    pub stats_version_hash: u64,
    /// Borrowed session environment.
    pub environment: &'a std::sync::Arc<PreparedPlanCacheEnvironment>,
    /// Borrowed `LIMIT` parameter values.
    pub limit_values: &'a [u64],
    /// Borrowed dirty table IDs.
    pub dirty_tables: &'a [i64],
    /// Borrowed table revision pairs.
    pub relate_version: &'a [(i64, u64)],
    /// Borrowed repeatable-read snapshot version pairs.
    pub snapshot_version: Option<&'a [(i64, u64)]>,
}

impl PhysicalPlanCacheKeyRef<'_> {
    /// Materializes an owned [`PhysicalPlanCacheKey`] for insertion on a miss.
    #[must_use]
    pub fn to_owned_key(&self) -> PhysicalPlanCacheKey {
        PhysicalPlanCacheKey {
            statement: std::sync::Arc::clone(self.statement),
            schema_version: self.schema_version,
            stats_version_hash: self.stats_version_hash,
            environment: std::sync::Arc::clone(self.environment),
            limit_values: self.limit_values.to_vec(),
            dirty_tables: self.dirty_tables.to_vec(),
            relate_version: self.relate_version.to_vec(),
            snapshot_version: self.snapshot_version.map(<[(i64, u64)]>::to_vec),
        }
    }
}

impl PhysicalPlanCacheKeyView for PhysicalPlanCacheKeyRef<'_> {
    #[inline]
    fn statement(&self) -> &std::sync::Arc<str> { self.statement }
    #[inline]
    fn schema_version(&self) -> u64 { self.schema_version }
    #[inline]
    fn stats_version_hash(&self) -> u64 { self.stats_version_hash }
    #[inline]
    fn environment(&self) -> &std::sync::Arc<PreparedPlanCacheEnvironment> { self.environment }
    #[inline]
    fn limit_values(&self) -> &[u64] { self.limit_values }
    #[inline]
    fn dirty_tables(&self) -> &[i64] { self.dirty_tables }
    #[inline]
    fn relate_version(&self) -> &[(i64, u64)] { self.relate_version }
    #[inline]
    fn snapshot_version(&self) -> Option<&[(i64, u64)]> { self.snapshot_version }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Go `PlanCacheKey` (`NewPlanCacheKey`): the statement, its schema and
/// statistics versions, the session environment, the LIMIT parameters, the
/// transaction's dirty tables and the tables' revisions.
pub struct PhysicalPlanCacheKey {
    /// The database and the statement's normalized text.
    pub statement: std::sync::Arc<str>,
    /// Go `SchemaMetaVersion`.
    pub schema_version: u64,
    /// Go `statsVerHash`.
    pub stats_version_hash: u64,
    /// The session facts the key carries.
    pub environment: std::sync::Arc<PreparedPlanCacheEnvironment>,
    /// Go `limitParams`.
    pub limit_values: Vec<u64>,
    /// Go `NewPlanCacheKey`'s dirty tables: the statement's tables this
    /// transaction has written, which plan with a `UnionScan` over them.
    pub dirty_tables: Vec<i64>,
    /// Go `PlanCacheStmt.RelateVersion`: each of the statement's tables and
    /// its `TableInfo.Revision` in the schema this execution reads (after
    /// `GetPlanFromPlanCache` step 3 swapped in a table changed since the
    /// transaction began), so a plan built over an older definition misses.
    pub relate_version: Vec<(i64, u64)>,
    /// Go `PlanCacheStmt.snapshotVersion` (40c5806c3f6): under repeatable
    /// read, a read-only statement over ordinary tables keys its entry by
    /// their revisions (and `schema_version` is 0), so an unrelated schema
    /// change keeps the plan.
    pub snapshot_version: Option<Vec<(i64, u64)>>,
}

impl PhysicalPlanCacheKeyView for PhysicalPlanCacheKey {
    #[inline]
    fn statement(&self) -> &std::sync::Arc<str> { &self.statement }
    #[inline]
    fn schema_version(&self) -> u64 { self.schema_version }
    #[inline]
    fn stats_version_hash(&self) -> u64 { self.stats_version_hash }
    #[inline]
    fn environment(&self) -> &std::sync::Arc<PreparedPlanCacheEnvironment> { &self.environment }
    #[inline]
    fn limit_values(&self) -> &[u64] { &self.limit_values }
    #[inline]
    fn dirty_tables(&self) -> &[i64] { &self.dirty_tables }
    #[inline]
    fn relate_version(&self) -> &[(i64, u64)] { &self.relate_version }
    #[inline]
    fn snapshot_version(&self) -> Option<&[(i64, u64)]> { self.snapshot_version.as_deref() }
}

impl std::hash::Hash for PhysicalPlanCacheKey {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self as &dyn PhysicalPlanCacheKeyView).hash(state);
    }
}

impl<'a> std::borrow::Borrow<dyn PhysicalPlanCacheKeyView + 'a> for PhysicalPlanCacheKey {
    #[inline]
    fn borrow(&self) -> &(dyn PhysicalPlanCacheKeyView + 'a) {
        self
    }
}

impl crate::plan_cache_lru::PlanCacheKey for PhysicalPlanCacheKey {
    fn memory_usage(&self) -> i64 {
        (std::mem::size_of::<Self>() + self.statement.len() + self.environment.memory_usage()
            - std::mem::size_of::<PreparedPlanCacheEnvironment>()
            + self.limit_values.capacity() * std::mem::size_of::<u64>()
            + self.dirty_tables.capacity() * std::mem::size_of::<i64>()
            + self.relate_version.capacity() * std::mem::size_of::<(i64, u64)>()
            + self.snapshot_version.as_ref().map_or(0, |versions| versions.capacity() * std::mem::size_of::<(i64, u64)>()))
            as i64
    }
}

/// Go's prepared-plan cache keys physical plans by the current parameter
/// types. Values with the same type rebuild one retained tree; a different
/// type gets its own physical enumeration instead of inheriting a path chosen
/// for an incompatible comparison domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(missing_docs)] // one variant per `Datum` kind
pub enum PreparedParameterType {
    Null,
    Int,
    UInt,
    Decimal {
        precision: i32,
        scale: i32,
    },
    /// Go `exactDecimalParamOffsets` (e953a09d9d5): a decimal COALESCE
    /// argument of a non-prepared UPDATE, which only an entry of the same
    /// precision and scale serves.
    ExactDecimal {
        precision: i32,
        scale: i32,
    },
    Real,
    Float32,
    String {
        charset: tidb_charset::Charset,
        collation: tidb_charset::Collation,
    },
    Bytes,
    Raw,
    BinaryLiteral,
    Bit,
    Duration,
    Enum,
    Set,
    Date,
    DateTime,
    Timestamp,
    Json,
    VectorFloat32,
    MinNotNull,
    MaxValue,
}

impl PreparedParameterType {
    #[must_use]
    /// The type of an execute-time parameter value.
    pub fn of(value: &tidb_datatype::Datum) -> Self {
        match value {
            tidb_datatype::Datum::Null => Self::Null,
            tidb_datatype::Datum::Int(_) => Self::Int,
            tidb_datatype::Datum::UInt(_) => Self::UInt,
            tidb_datatype::Datum::Decimal(value) => {
                let (precision, scale) = value.precision_and_frac();
                Self::Decimal { precision, scale }
            }
            tidb_datatype::Datum::Real(_) => Self::Real,
            tidb_datatype::Datum::Float32(_) => Self::Float32,
            tidb_datatype::Datum::String(value) => Self::String {
                charset: value.charset(),
                collation: value.collation(),
            },
            tidb_datatype::Datum::Bytes(_) => Self::Bytes,
            tidb_datatype::Datum::Raw(_) => Self::Raw,
            tidb_datatype::Datum::BinaryLiteral(_) => Self::BinaryLiteral,
            tidb_datatype::Datum::Bit(_) => Self::Bit,
            tidb_datatype::Datum::Duration(_) => Self::Duration,
            tidb_datatype::Datum::Enum(_, _) => Self::Enum,
            tidb_datatype::Datum::Set(_, _) => Self::Set,
            tidb_datatype::Datum::Time(value) => match value.kind() {
                tidb_datatype::TimeType::Date => Self::Date,
                tidb_datatype::TimeType::DateTime => Self::DateTime,
                tidb_datatype::TimeType::Timestamp => Self::Timestamp,
            },
            tidb_datatype::Datum::Json(_) => Self::Json,
            tidb_datatype::Datum::VectorFloat32(_) => Self::VectorFloat32,
            tidb_datatype::Datum::MinNotNull => Self::MinNotNull,
            tidb_datatype::Datum::MaxValue => Self::MaxValue,
        }
    }

    /// Go `PlanCacheValue.matchesParamTypes`' type at an exact-decimal
    /// offset: a decimal is served only by an equal precision and scale.
    #[must_use]
    pub fn exact(self) -> Self {
        match self {
            Self::Decimal { precision, scale } => Self::ExactDecimal { precision, scale },
            other => other,
        }
    }

    /// Go `checkTypesCompatibility4PC`: decimal precision and scale are
    /// asymmetric. A plan generated for a wider decimal can serve a narrower
    /// value, but the reverse must enumerate a new physical plan.
    fn compatible_with(self, actual: Self) -> bool {
        match (self, actual) {
            (
                Self::Decimal {
                    precision: expected_precision,
                    scale: expected_scale,
                },
                Self::Decimal {
                    precision: actual_precision,
                    scale: actual_scale,
                },
            ) => expected_precision >= actual_precision && expected_scale >= actual_scale,
            _ => self == actual,
        }
    }
}

/// Go `checkTypesCompatibility4PC` over a statement's parameter types.
#[must_use]
pub fn prepared_parameter_types_compatible(
    expected: &[PreparedParameterType],
    actual: &[PreparedParameterType],
) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|(expected, actual)| expected.compatible_with(*actual))
}

/// Whether the statement calls a sequence builtin, whose name the executor
/// validates again when it opens.
#[must_use]
pub fn statement_contains_sequence_functions(stmt: &tidb_ast::Stmt) -> bool {
    struct SequenceFunctionMarker {
        found: bool,
    }

    impl tidb_ast::VisitorRef for SequenceFunctionMarker {
        fn enter(&mut self, node: &dyn std::any::Any) -> bool {
            let Some(expr) = node.downcast_ref::<tidb_ast::Expr>() else {
                return self.found;
            };
            let (tidb_ast::Expr::Func { name, .. } | tidb_ast::Expr::GenericFuncCall { name, .. }) =
                expr
            else {
                return self.found;
            };
            self.found = matches!(
                name.to_ascii_lowercase().as_str(),
                "nextval" | "lastval" | "setval"
            );
            self.found
        }

        fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
            true
        }
    }

    let mut marker = SequenceFunctionMarker { found: false };
    
    tidb_ast::Visitable::accept_ref(stmt, &mut marker);
    marker.found
}

/// The parameters a `LIMIT` reads (Go `PlanCacheStmt.limits`), in order.
#[must_use]
pub fn prepared_limit_parameter_orders(stmt: &tidb_ast::Stmt) -> Vec<usize> {
    struct LimitMarkerCollector {
        orders: Vec<usize>,
    }

    impl tidb_ast::VisitorRef for LimitMarkerCollector {
        fn enter(&mut self, node: &dyn std::any::Any) -> bool {
            let Some(limit) = node.downcast_ref::<tidb_ast::Limit>() else {
                return false;
            };
            for expression in std::iter::once(&limit.count).chain(limit.offset.as_ref()) {
                if let tidb_ast::Expr::ParamMarker { order, .. } = expression {
                    self.orders.push(*order);
                }
            }
            false
        }

        fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
            true
        }
    }

    
    let mut collector = LimitMarkerCollector { orders: Vec::new() };
    tidb_ast::Visitable::accept_ref(stmt, &mut collector);
    collector.orders.sort_unstable();
    collector.orders.dedup();
    collector.orders
}

/// Go `planCacheStmtProcessor`'s table names of a query, pinned to
/// `current_database`. Walks the entire AST via `tidb_ast::Visitor` so tables
/// referenced inside `WHERE`/`SELECT`/`HAVING`/`ON`/`ORDER BY` subqueries and
/// `WITH` CTEs are included alongside top-level `FROM` tables.
pub fn collect_prepared_table_names(
    query: &tidb_ast::QueryStmt,
    current_database: &str,
    names: &mut Vec<(tidb_ast::Name, tidb_ast::Name)>,
) {
    struct Collector<'a> {
        current_database: &'a str,
        names: &'a mut Vec<(tidb_ast::Name, tidb_ast::Name)>,
    }

    impl tidb_ast::Visitor for Collector<'_> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            let Some(table_ref) = node.downcast_ref::<tidb_ast::TableRef>() else {
                return false;
            };
            if let Ok((database, table)) =
                tidb_infoschema::split_table_path(&table_ref.name, self.current_database)
            {
                let item = (database.into(), table.into());
                if !self.names.contains(&item) {
                    self.names.push(item);
                }
            }
            false
        }

        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            true
        }
    }

    let mut query = query.clone();
    let mut collector = Collector {
        current_database,
        names,
    };
    use tidb_ast::Visitable as _;
    query.accept(&mut collector);
}

/// Whether a DML statement is one the plan cache serves (INSERT, UPDATE,
/// DELETE).
#[must_use]
pub fn prepared_dml_kind(dml: &tidb_ast::DmlStmt) -> bool {
    matches!(
        dml,
        tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
    )
}

/// Go `planCacheStmtProcessor`'s table names of a DML statement, its
/// INSERT target included.
#[must_use]
pub fn prepared_dml_table_names(
    statement: &tidb_ast::Stmt,
    current_database: &str,
) -> Vec<(tidb_ast::Name, tidb_ast::Name)> {
    struct Collector<'a> {
        current_database: &'a str,
        names: Vec<(tidb_ast::Name, tidb_ast::Name)>,
    }

    impl tidb_ast::Visitor for Collector<'_> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            let Some(table_ref) = node.downcast_ref::<tidb_ast::TableRef>() else {
                return false;
            };
            if let Ok((database, table)) =
                tidb_infoschema::split_table_path(&table_ref.name, self.current_database)
            {
                let name = (database.into(), table.into());
                if !self.names.contains(&name) {
                    self.names.push(name);
                }
            }
            false
        }

        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            true
        }
    }

    let mut statement = statement.clone();
    let mut collector = Collector {
        current_database,
        names: Vec::new(),
    };
    use tidb_ast::Visitable as _;
    statement.accept(&mut collector);
    if let tidb_ast::Stmt::Dml(dml) = statement {
        if let tidb_ast::DmlStmt::Insert(insert) = dml.as_ref() {
            if let Ok((database, table)) =
                tidb_infoschema::split_table_path(&insert.table, current_database)
            {
                let target = (database.into(), table.into());
                if !collector.names.contains(&target) {
                    collector.names.push(target);
                }
            }
        }
    }
    collector.names
}

/// Go `GeneratePlanCacheStmtWithAST`'s `PlanCacheStmt` over a statement
/// whose names `handleTableName` pinned to `current_database`, reading
/// `table_names`.
#[must_use]
pub fn generate_plan_cache_stmt_with_ast(
    stmt: &tidb_ast::Stmt,
    parameter_count: usize,
    current_database: &str,
    table_names: Vec<(tidb_ast::Name, tidb_ast::Name)>,
) -> crate::plan_cache::PlanCacheStmt {
    let table_keys: Vec<tidb_infoschema::CatalogTableKey> = table_names
        .iter()
        .map(|(database, table)| tidb_infoschema::CatalogTableKey::new(database, table))
        .collect();
    crate::plan_cache::PlanCacheStmt {
        current_database: current_database.to_owned(),
        stats_table_keys: table_keys.clone(),
        table_keys,
        parameter_count,
        limit_parameter_orders: prepared_limit_parameter_orders(stmt),
        stmt_info: PlanCacheStmtInfo::of(stmt),
        statement: stmt.clone(),
        last_limit_values: tidb_goruntime::sync::Mutex::default(),
        resolved_tables: tidb_goruntime::sync::Mutex::default(),
        cache_key: crate::plan_cache::statement_key(current_database, &stmt.restore()).into(),
        table_names,
        contains_sequence_functions: statement_contains_sequence_functions(stmt),
        read_only: stmt.is_read_only(true),
        exact_decimal_param_offsets: Vec::new(),
    }
}

/// The memo of a session's last [`PreparedPlanCacheEnvironment`], keyed by
/// what invalidates it.
pub struct PreparedPlanCacheEnvironmentCache {
    vars_generation: u64,
    blacklist_generation: u64,
    in_transaction: bool,
    in_restricted_sql: bool,
    restricted_read_only: bool,
    super_read_only: bool,
    pessimistic_transaction: bool,
    autocommit: bool,
    environment: Option<std::sync::Arc<PreparedPlanCacheEnvironment>>,
}

/// What Go `NewPlanCacheKey` and `GetPlanFromPlanCache` read off `sctx`.
pub trait PlanCacheSessionContext {
    /// Go `sctx.GetSessionVars()`.
    fn get_session_vars(&self) -> &tidb_variable::SessionVars;
    /// Whether the statement reads a snapshot of its own.
    fn has_stmt_snapshot(&self) -> bool;
    /// Go `sctx.GetSessionVars().InTxn()`.
    fn txn_active(&self) -> bool;
    /// The tables this transaction staged writes for.
    fn txn_dirty_table_ids(&self) -> tidb_kv::staged_writes::DirtyTableIds;
    /// The effective historical read timestamp, if any.
    fn effective_read_ts(&self) -> Option<u64>;
    /// Go `EnableExternalTSRead`.
    fn enable_external_ts_read(&self) -> bool;
    /// The generation of the published expression-pushdown blacklist.
    fn pushdown_blacklist_generation(&self) -> u64;
    /// Go `IsAutocommit`.
    fn is_autocommit_txn(&self) -> bool;
    /// Whether the statement runs in a pessimistic transaction.
    fn txn_is_pessimistic(&self) -> bool;
    /// Go `domain.StatsHandle()`.
    fn domain_stats_handle(&self) -> std::sync::Arc<tidb_stats_handle::StatsHandle>;
    /// Go `ForeignKeyChecks`.
    fn fk_checks_enabled(&self) -> bool;
    /// The session's environment memo.
    fn plan_cache_environment_memo(
        &self,
    ) -> &std::cell::RefCell<Option<PreparedPlanCacheEnvironmentCache>>;
}

/// Go `PlanCacheStmt.SnapshotTSEvaluator`: how every EXECUTE of a statement
/// PREPAREd as a stale read finds its read ts, as the PREPARE's stale read
/// processor left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotTsEvaluator {
    /// Go `OnSelectTable`'s `parseAndValidateAsOf` over the table's `AS OF`:
    /// the expression the retained statement carries, evaluated again by
    /// each EXECUTE.
    AsOf,
    /// Go `setEvaluatedTS`'s evaluator: the `@@tx_read_ts` PREPARE used.
    Ts(u64),
    /// Go `getTsEvaluatorFromReadStaleness`: `CalculateTsWithReadStaleness`
    /// over the `tidb_read_staleness` PREPARE saw, at each EXECUTE's now.
    ReadStaleness(i64),
}

/// Go `TblInfo2UnionScan`'s dirty tables, as the physical plan cache keys
/// them: what this transaction has staged, none inside a statement
/// snapshot.
pub fn plan_cache_dirty_tables<S: PlanCacheSessionContext + ?Sized>(session: &S) -> tidb_kv::staged_writes::DirtyTableIds {
    // Nothing is dirty outside a transaction: the tracker keeps what the
    // last autocommit statement staged until the next one opens.
    if session.has_stmt_snapshot() || !session.txn_active() {
        tidb_kv::staged_writes::DirtyTableIds::new()
    } else {
        session.txn_dirty_table_ids()
    }
}

/// The session's plan-cache environment, `None` when the statement may not
/// use the cache (stale and external-TS reads).
pub fn prepared_plan_cache_environment<S: PlanCacheSessionContext + ?Sized>(
    session: &S,
) -> Option<std::sync::Arc<PreparedPlanCacheEnvironment>> {
    if session.effective_read_ts().is_some()
        || session.get_session_vars().txn_read_ts() != 0
        || session.enable_external_ts_read()
    {
        return None;
    }
    let vars_generation = session.get_session_vars().generation();
    let blacklist_generation = session.pushdown_blacklist_generation();
    let in_transaction = session.txn_active();
    let in_restricted_sql = session.get_session_vars().restricted_sql;
    let restricted_read_only = session.get_session_vars().restricted_read_only();
    let super_read_only = session.get_session_vars().super_read_only();
    let autocommit = session.is_autocommit_txn();
    let pessimistic_transaction = session.txn_is_pessimistic();
    if let Some(cached) = session.plan_cache_environment_memo().borrow().as_ref() {
        if cached.vars_generation == vars_generation
            && cached.blacklist_generation == blacklist_generation
            && cached.in_transaction == in_transaction
            && cached.in_restricted_sql == in_restricted_sql
            && cached.restricted_read_only == restricted_read_only
            && cached.super_read_only == super_read_only
            && cached.autocommit == autocommit
            && cached.pessimistic_transaction == pessimistic_transaction
        {
            return cached.environment.clone();
        }
    }
    let sql_select_limit = session.get_session_vars().system_value("sql_select_limit");
    let read_staleness = session
        .get_session_vars()
        .system_value(tidb_vardef::tidb_vars::TIDB_READ_STALENESS);
    let environment = (session.get_session_vars().snapshot_ts() == 0
        && !read_staleness
            .is_ok_and(|value| value.trim().parse::<i64>().is_ok_and(|value| value != 0)))
    .then(|| {
        std::sync::Arc::new(
            PreparedPlanCacheEnvironment::new(
                session.get_session_vars().sql_mode(),
                session
                    .get_session_vars()
                    .get_system("time_zone")
                    .unwrap_or_default(),
                blacklist_generation,
            )
            .with_stats_handle(session.domain_stats_handle())
            .with_user_identity(
                session
                    .get_session_vars()
                    .current_user
                    .as_deref()
                    .unwrap_or_default()
                    .to_owned(),
            )
            .with_pessimistic_transaction(pessimistic_transaction)
            .with_read_only_mode(in_restricted_sql, restricted_read_only, super_read_only)
            .with_repeatable_read(
                session.get_session_vars().isolation_level_for_new_txn(in_transaction) == "REPEATABLE-READ",
            )
            .with_shared_lock_promotion(session.get_session_vars().shared_lock_promotion())
            .with_foreign_key_checks(session.fk_checks_enabled())
            .with_enable_alternative_logical_plans(session.get_session_vars().enable_alternative_logical_plans())
            .with_access_path_switches(
                session.get_session_vars().max_keys_read(true) > 0,
                session.get_session_vars().enable_skip_scan_unrecorded(),
            )
            .with_session_state(
                session
                    .get_session_vars()
                    .get_system("character_set_connection")
                    .unwrap_or_default(),
                session
                    .get_session_vars()
                    .get_system("collation_connection")
                    .unwrap_or_default(),
                session.get_session_vars().partition_prune_mode().to_owned(),
                session
                    .get_session_vars()
                    .get_system(tidb_vardef::tidb_vars::TIDB_ISOLATION_READ_ENGINES)
                    .unwrap_or_default(),
                sql_select_limit.map(std::borrow::Cow::into_owned).unwrap_or_default(),
                in_transaction,
                autocommit,
                session
                    .get_session_vars()
                    .get_system(tidb_vardef::tidb_vars::TIDB_PLAN_CACHE_INVALIDATION_ON_FRESH_STATS)
                    .as_deref()
                    != Ok("OFF"),
            )
            .with_no_backslash_escapes_in_like(
                session
                    .get_session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_NO_BACKSLASH_ESCAPES_IN_LIKE)
                    .as_deref()
                    != Ok("OFF"),
            )
            .with_cache_admission(
                session
                    .get_session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_PLAN_CACHE_MAX_PLAN_SIZE)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(tidb_vardef::defaults::DEF_TIDB_PLAN_CACHE_MAX_PLAN_SIZE as u64),
                session
                    .get_session_vars()
                    .optimizer_fix_control()
                    .get_bool_with_default(tidb_fixcontrol::FIX_45798, true),
            )
            .with_cache_switches(
                session.get_session_vars().system_bool(
                    tidb_vardef::tidb_vars::TIDB_ENABLE_PLAN_CACHE_FOR_PARAM_LIMIT,
                    tidb_vardef::defaults::DEF_TIDB_ENABLE_PLAN_CACHE_FOR_PARAM_LIMIT,
                ),
                session.get_session_vars().system_bool(
                    tidb_vardef::tidb_vars::TIDB_ENABLE_PLAN_CACHE_FOR_SUBQUERY,
                    tidb_vardef::defaults::DEF_TIDB_ENABLE_PLAN_CACHE_FOR_SUBQUERY,
                ),
            )
            .with_opt_objective_determinate(
                session
                    .get_session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_OPT_OBJECTIVE)
                    .is_ok_and(|value| {
                        value
                            .eq_ignore_ascii_case(tidb_vardef::tidb_vars::OPT_OBJECTIVE_DETERMINATE)
                    }),
            ),
        )
    });
    *session.plan_cache_environment_memo().borrow_mut() = Some(PreparedPlanCacheEnvironmentCache {
        vars_generation,
        blacklist_generation,
        in_transaction,
        in_restricted_sql,
        restricted_read_only,
        super_read_only,
        pessimistic_transaction,
        autocommit,
        environment: environment.clone(),
    });
    environment
}

/// [`prepared_plan_cache_environment`] under the binding `binding_sql` the
/// statement matched.
pub fn prepared_plan_cache_environment_for_binding<S: PlanCacheSessionContext + ?Sized>(
    session: &S,
    binding_sql: Option<&str>,
) -> Option<std::sync::Arc<PreparedPlanCacheEnvironment>> {
    let environment = prepared_plan_cache_environment(session)?;
    // Without a binding the key holds no binding SQL and no skip-stats bit:
    // the memoized environment already is that key.
    let Some(binding_sql) = binding_sql.filter(|sql| !sql.is_empty()) else {
        return Some(environment);
    };
    let binding_sql = Some(binding_sql);
    Some(std::sync::Arc::new(
        environment.as_ref().clone().with_binding_sql(
            binding_sql,
            session
                .get_session_vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_PLAN_CACHE_SKIP_STATS_ON_BINDING)
                .as_deref()
                != Ok("OFF"),
        ),
    ))
}

#[cfg(test)]
mod cached_env_hash_tests {
    use super::*;

    #[test]
    fn with_enable_alternative_logical_plans_invalidates_cached_env_hash() {
        let base = PreparedPlanCacheEnvironment::default();
        let h_default = base.env_hash();
        let toggled = base
            .clone()
            .with_enable_alternative_logical_plans(!base.enable_alternative_logical_plans);
        assert_ne!(base, toggled);
        assert_ne!(h_default, toggled.env_hash());
        let restored = toggled
            .clone()
            .with_enable_alternative_logical_plans(base.enable_alternative_logical_plans);
        assert_eq!(base, restored);
        assert_eq!(h_default, restored.env_hash());
    }

    #[test]
    fn with_read_only_mode_invalidates_cached_env_hash() {
        let base = PreparedPlanCacheEnvironment::default();
        let h_default = base.env_hash();
        for (restricted_sql, restricted_ro, super_ro) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let toggled = base
                .clone()
                .with_read_only_mode(restricted_sql, restricted_ro, super_ro);
            assert_ne!(base, toggled);
            assert_ne!(h_default, toggled.env_hash());
        }
    }
}

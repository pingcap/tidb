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

//! Go `pkg/planner/core/operator/logicalop/logical_cte.go`: `LogicalCTE` and
//! the `CTEClass` it points at, and
//! `pkg/planner/core/operator/logicalop/logical_cte_table.go`:
//! `LogicalCTETable`, the reference to a materialised CTE.
//!
//! SEED of `pkg/planner/core`. Both were `LogicalPlan` placeholder arms
//! before this batch.
//!
//! # Where this port DOES share, and why
//!
//! The [`crate`] header's rule is that the CHILD edge is owned, never
//! `Arc`. A CTE is the one place in `logicalop` where Go shares deliberately and
//! the sharing is load-bearing rather than incidental:
//!
//! * `LogicalCTE.Cte *CTEClass` is one class per CTE and one `LogicalCTE` per
//!   REFERENCE to it. `PredicatePushDown` appends to `Cte.PushDownPredicates`
//!   from every reference, and `DeriveStats` reads the accumulated list once;
//!   an owned copy per reference would silently lose every predicate but one.
//! * `LogicalCTE.SeedStat *property.StatsInfo` is aliased by every
//!   `LogicalCTETable` for the same storage. Go's `DeriveStats` writes
//!   `*p.SeedStat = *resStat` — assigning THROUGH the pointer, with the source
//!   comment "Changing the pointer so that SeedStat in LogicalCTETable can get
//!   the new stat".
//!
//! Both use [`Arc`]`<`[`RwLock`]`<...>>` so a cached physical plan can
//! retain the same class across threads. This preserves Go's pointer sharing,
//! not a relaxation of the child rule: neither is a child edge, and neither is
//! reached by a tree walk.

use std::sync::Arc;
use tidb_goruntime::sync::RwLock;

use tidb_expr::column::{Column, CorrelatedColumn};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::extract_cor_columns;

use crate::{BaseLogicalPlan, LogicalPlan};
use tidb_planner_core_base::{PlanError, PossiblePropertiesInfo};
use tidb_planner_property::stats_info::StatsInfo;

/// Go `logicalop.CTEClass` (`logical_cte.go:51`): "holds the information and
/// plan for a CTE".
///
/// Go's own note: most fields mirror `cteInfo`, but `cteInfo` is used while
/// BUILDING the plan and `CTEClass` is used for building the executor too.
#[derive(Debug, Default)]
pub struct CteClass {
    /// Go `IsDistinct`: the union between the seed and the recursive part is
    /// `DISTINCT` rather than `ALL`.
    pub is_distinct: bool,
    /// Go `SeedPartLogicalPlan`.
    ///
    /// Boxed because a plan cannot contain itself by value. This is a separate
    /// tree ROOT, not a child edge — no walk on [`LogicalPlan`] descends into
    /// it, and it must be torn down with
    /// [`LogicalPlan::dismantle`](crate::LogicalPlan::dismantle)
    /// separately.
    pub seed_part_logical_plan: Option<Box<LogicalPlan>>,
    /// Go `RecursivePartLogicalPlan`, `None` for a non-recursive CTE.
    pub recursive_part_logical_plan: Option<Box<LogicalPlan>>,
    /// Go `SeedPartPhysicalPlan`, filled once by the optimizer and shared by
    /// every reference to this CTE.
    pub seed_part_physical_plan: Option<Box<dyn tidb_planner_core_base::PhysicalPlanHandle>>,
    /// Go `RecursivePartPhysicalPlan`; absent for a non-recursive CTE.
    pub recursive_part_physical_plan: Option<Box<dyn tidb_planner_core_base::PhysicalPlanHandle>>,
    /// Go `IDForStorage`.
    pub id_for_storage: i32,
    /// Go `OptFlag`: the optimiser flag set for the whole CTE.
    pub opt_flag: u64,
    /// Go `HasLimit`.
    pub has_limit: bool,
    /// Go `LimitBeg`.
    pub limit_beg: u64,
    /// Go `LimitEnd`.
    pub limit_end: u64,
    /// Go `IsInApply`.
    pub is_in_apply: bool,
    /// Go `PushDownPredicates`: "may be push-downed by different references",
    /// which is why the class is shared; see this module's header.
    pub push_down_predicates: Vec<Expression>,
    /// Go `ColumnMap`, keyed by the column's `HashCode`.
    pub column_map: std::collections::BTreeMap<Vec<u8>, Column>,
    /// Go `IsOuterMostCTE`.
    pub is_outer_most_cte: bool,
}

impl CteClass {
    /// Go `CTEClass.MemoryUsage` (`logical_cte.go`). Logical plans are not
    /// charged; physical plans and expressions are, even when shared.
    pub fn memory_usage(&self) -> i64 {
        /// Go `emptyCTEClassSize`.
        const EMPTY_CTE_CLASS_SIZE: i64 = 160;
        EMPTY_CTE_CLASS_SIZE + self
            .seed_part_physical_plan
            .as_ref()
            .map_or(0, |p| p.memory_usage())
            + self
                .recursive_part_physical_plan
                .as_ref()
                .map_or(0, |p| p.memory_usage())
            + self
                .push_down_predicates
                .iter()
                .map(Expression::memory_usage)
                .sum::<i64>()
            + self
                .column_map
                .iter()
                .map(|(key, column)| 16 + key.len() as i64 + 8 + column.memory_usage())
                .sum::<i64>()
    }
}

/// Go `logicalop.LogicalCTE` (`logical_cte.go:34`).
#[derive(Clone, Debug, Default)]
pub struct LogicalCTE {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `Cte *CTEClass`; see this module's header for the `Arc`.
    pub cte: Option<Arc<RwLock<CteClass>>>,
    /// Go `CteAsName`.
    pub cte_as_name: String,
    /// Go `CteName`.
    pub cte_name: String,
    /// Go `SeedStat *property.StatsInfo`, aliased by every
    /// [`LogicalCTETable`] for the same storage.
    pub seed_stat: Option<Arc<RwLock<StatsInfo>>>,
    /// Go `OnlyUsedAsStorage`.
    pub only_used_as_storage: bool,
}

impl LogicalCTE {
    /// Go `plancodec.TypeCTE`.
    pub const TYPE: &'static str = "CTE";

    /// Go `LogicalCTE.Init(ctx, offset)` (`logical_cte.go:45`).
    #[must_use]
    pub fn new(base: BaseLogicalPlan, cte: Arc<RwLock<CteClass>>) -> Self {
        Self {
            base,
            cte: Some(cte),
            cte_as_name: String::new(),
            cte_name: String::new(),
            seed_stat: None,
            only_used_as_storage: false,
        }
    }

    /// Go `LogicalCTE.PredicatePushDown(predicates)`. A CTE never absorbs a
    /// filter on its parent's behalf: the predicates all stay above it, and a
    /// copy resolved against the seed's columns is recorded on the shared
    /// class. `LogicalCTE.DeriveStats` optimizes the seed under the DNF of
    /// what every reference recorded, so a reference without a predicate
    /// records a literal `1`, which keeps the others' from restricting it.
    ///
    /// Outside an apply a correlated predicate is not recorded: "The filter
    /// might change the correlated status of the cte."
    pub fn predicate_push_down(&self, predicates: &[Expression]) {
        // The storage of a `LogicalSequence` is one of its first children, and
        // Go's `LogicalSequence.PredicatePushDown` visits only the last.
        if self.only_used_as_storage {
            return;
        }
        let Some(cte) = &self.cte else {
            return;
        };
        let mut cte = cte.write().unwrap();
        if cte.recursive_part_logical_plan.is_some() || !cte.is_outer_most_cte {
            return;
        }
        let resolved = predicates
            .iter()
            .filter(|pred| cte.is_in_apply || extract_cor_columns(pred).is_empty())
            .map(|pred| tidb_planner_core_rule_util::resolve_expr_and_replace(pred, &cte.column_map))
            .collect();
        let recorded = tidb_expr::simple_expr::compose_cnf_condition(resolved)
            .unwrap_or_else(|| Expression::Constant(tidb_expr::constant::Constant::new_one()));
        cte.push_down_predicates.push(recorded);
    }

    /// Go `LogicalCTE.PruneColumns(_)` (`logical_cte.go:132`), whose whole body
    /// is `return p, nil`.
    ///
    /// Go's comment says why, and it is not an omission: "LogicalCTE just do an
    /// empty function call. It's logical optimize is indivisual phase." The
    /// seed is optimised as its own plan, so this operator's parent cannot
    /// prune through it.
    #[must_use]
    pub const fn prune_columns_local() -> bool {
        false
    }

    /// Go `LogicalCTE.PushDownTopN(topN)` (`logical_cte.go:139`): a TopN never
    /// enters a CTE, it is simply ATTACHED above it.
    ///
    /// See [`crate::LogicalTopN::attach_child`], which is where the
    /// TopN may still collapse into a limit.
    #[must_use]
    pub fn push_down_topn(
        self,
        allocator: &tidb_planner_core_base::PlanIdAllocator,
        topn: Option<crate::LogicalTopN>,
    ) -> LogicalPlan {
        let plan = LogicalPlan::CTE(Box::new(self));
        match topn {
            Some(topn) => topn.attach_child(plan, allocator),
            None => plan,
        }
    }

    /// Go `LogicalCTE.DeriveStats(_, selfSchema, _, reloads)`. The class is
    /// optimized here, the first time any reference's statistics are needed,
    /// under the predicates the references have recorded by then.
    ///
    /// # Errors
    ///
    /// The optimization's error, or a class without its plans.
    pub fn derive_stats(
        &mut self,
        self_schema: &Schema,
        reloads: &[bool],
        env: &crate::rewrite::DeriveStatsEnv<'_>,
    ) -> Result<(StatsInfo, bool), PlanError> {
        let missing = |what: &str| PlanError::internal(format!("LogicalCTE.DeriveStats: {what} is nil"));
        if !matches!(reloads, [true]) {
            if let Some(existing) = self.base.base.stats_info() {
                return Ok((existing.clone(), false));
            }
        }
        let class = self.cte.clone().ok_or_else(|| missing("CTEClass"))?;
        if class.read().unwrap().seed_part_physical_plan.is_none() {
            if let Some((context, optimizer)) =
                env.rule_context.and_then(|context| context.cte_optimizer.map(|optimizer| (context, optimizer)))
            {
                optimizer.optimize_cte(&class, self.seed_stat.as_ref(), context)?;
            }
        }
        let class = class.read().unwrap();
        // Go `if p.OnlyUsedAsStorage { p.SetChildren(p.Cte.SeedPartLogicalPlan) }`:
        // a shared CTE's producer plans its seed as its child.
        let seed_part = class.seed_part_logical_plan.as_deref();
        if let Some(seed) = seed_part.filter(|_| self.only_used_as_storage) {
            self.base.set_children(vec![seed.clone()]);
        }
        let seed_stats = class
            .seed_part_physical_plan
            .as_deref()
            .ok_or_else(|| missing("seed physical plan"))?
            .stats_info()
            .ok_or_else(|| missing("seed stats"))?;
        let seed_schema = seed_part.and_then(LogicalPlan::schema).ok_or_else(|| missing("seed schema"))?;
        // Go reads `RecursivePartLogicalPlan.StatsInfo()`: the logical root,
        // whose projection the physical plan may have eliminated.
        let recursive = class
            .recursive_part_logical_plan
            .as_deref()
            .map(|logical| {
                Ok::<_, PlanError>((
                    logical.stats_info().ok_or_else(|| missing("recursive stats"))?,
                    logical.schema().ok_or_else(|| missing("recursive schema"))?,
                ))
            })
            .transpose()?;
        Ok(self.set_stats_of_parts(
            seed_stats,
            seed_schema,
            recursive,
            class.is_distinct,
            self_schema,
            env.group_ndv_skew_ratio,
        ))
    }

    /// The statistics of a CTE from its two parts'. The mapping is
    /// positional: the i-th output column takes the NDV of the seed's i-th
    /// column, because a reference renames but does not reorder, and the
    /// recursive part's NDVs are added on top. A recursive `UNION ALL` adds
    /// the recursive part's rows; a `UNION DISTINCT` takes the NDV of all its
    /// columns.
    ///
    /// This also writes through [`Self::seed_stat`], which is what makes every
    /// [`LogicalCTETable`] for the same storage see the seed's profile.
    pub(crate) fn set_stats_of_parts(
        &mut self,
        seed_profile: &StatsInfo,
        seed_schema: &Schema,
        recursive: Option<(&StatsInfo, &Schema)>,
        is_distinct: bool,
        self_schema: &Schema,
        group_ndv_skew_ratio: f64,
    ) -> (StatsInfo, bool) {
        if let Some(seed_stat) = &self.seed_stat {
            *seed_stat.write().unwrap() = seed_profile.clone();
        }
        let mut row_count = seed_profile.row_count();
        let mut ndvs: Vec<(i64, f64)> = self_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let from_seed = seed_schema
                    .columns
                    .get(i)
                    .and_then(|seed_col| seed_profile.col_ndvs().get(&seed_col.unique_id))
                    .copied()
                    .unwrap_or(0.0);
                (col.unique_id, from_seed)
            })
            .collect();
        if let Some((recur, recur_schema)) = recursive {
            for (i, entry) in ndvs.iter_mut().enumerate() {
                entry.1 += recur_schema
                    .columns
                    .get(i)
                    .and_then(|recur_col| recur.col_ndvs().get(&recur_col.unique_id))
                    .copied()
                    .unwrap_or(0.0);
            }
            if is_distinct {
                let profile = StatsInfo::new(row_count, ndvs.iter().copied());
                let columns = self_schema.columns.iter().map(|column| column.unique_id).collect::<Vec<_>>();
                row_count = tidb_planner_cardinality::derive_stats::estimate_cols_ndv_with_matched_len_and_skew_ratio(
                    &columns,
                    &profile,
                    group_ndv_skew_ratio,
                )
                .0;
            } else {
                row_count += recur.row_count();
            }
        }
        let stats = StatsInfo::new(row_count, ndvs);
        self.base.base.set_stats(Some(stats.clone()));
        (stats, true)
    }

    /// Go `LogicalCTE.PreparePossibleProperties(_, childrenProperties)`
    /// (`logical_cte.go:239`): a CTE offers NO order, and its TiFlash capability
    /// comes from its children when it HAS any and from the SEED plan
    /// otherwise.
    ///
    /// Note the difference from every other operator: Go ignores nil children
    /// entirely here and takes the first NON-NIL one's answer as the seed of
    /// the conjunction, rather than starting from `len(children) > 0`. A CTE
    /// whose children are all nil falls through to the seed.
    pub fn prepare_possible_properties(
        &mut self,
        children_properties: &[Option<PossiblePropertiesInfo>],
        seed_has_tiflash: bool,
    ) -> PossiblePropertiesInfo {
        let mut has_tiflash = false;
        let mut has_valid_child = false;
        for child in children_properties.iter().flatten() {
            if has_valid_child {
                has_tiflash = has_tiflash && child.has_tiflash;
            } else {
                has_tiflash = child.has_tiflash;
                has_valid_child = true;
            }
        }
        if !has_valid_child {
            has_tiflash = seed_has_tiflash;
        }
        self.base.set_has_tiflash(has_tiflash);
        PossiblePropertiesInfo {
            orders: Vec::new(),
            has_tiflash,
        }
    }

    /// Go `LogicalCTE.ExtractCorrelatedCols()` (`logical_cte.go:271`): the
    /// correlated columns of the SEED subtree, then of the recursive one.
    ///
    /// This is the only operator whose correlated columns come from a plan that
    /// is not one of its children; see [`crate::correlated_misc::extract_correlated_cols_4_logical_plan`].
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        let Some(cte) = &self.cte else {
            return Vec::new();
        };
        let cte = cte.read().unwrap();
        let mut cor_cols = Vec::new();
        if let Some(seed) = &cte.seed_part_logical_plan {
            cor_cols.extend(crate::correlated_misc::extract_correlated_cols_4_logical_plan(seed));
        }
        if let Some(recursive) = &cte.recursive_part_logical_plan {
            cor_cols.extend(crate::correlated_misc::extract_correlated_cols_4_logical_plan(recursive));
        }
        cor_cols
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    ///
    /// The `Arc`s are cloned as HANDLES, which is exactly Go's pointer copy: a
    /// shallow copy of a `LogicalCTE` still refers to the same `CTEClass`.
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            cte: self.cte.clone(),
            cte_as_name: self.cte_as_name.clone(),
            cte_name: self.cte_name.clone(),
            seed_stat: self.seed_stat.clone(),
            only_used_as_storage: self.only_used_as_storage,
        }
    }
}

/// Go `logicalop.LogicalCTETable` (`logical_cte_table.go:24`): a reference to
/// the materialised result of a [`LogicalCTE`].
#[derive(Clone, Debug, Default)]
pub struct LogicalCTETable {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `SeedStat`, the SAME profile the producing [`LogicalCTE`] writes
    /// through; see that module header.
    pub seed_stat: Option<Arc<RwLock<StatsInfo>>>,
    /// Go `Name`.
    pub name: String,
    /// Go `IDForStorage`.
    pub id_for_storage: i32,
    /// Go `SeedSchema`, used "only in columnStatsUsageCollector to get column
    /// mapping".
    pub seed_schema: Option<Schema>,
}

impl LogicalCTETable {
    /// Go `plancodec.TypeCTETable`.
    pub const TYPE: &'static str = "CTETable";

    /// Go `LogicalCTETable.Init(ctx, offset)` (`logical_cte_table.go:36`).
    #[must_use]
    pub fn new(base: BaseLogicalPlan, seed_stat: Arc<RwLock<StatsInfo>>) -> Self {
        Self {
            base,
            seed_stat: Some(seed_stat),
            name: String::new(),
            id_for_storage: 0,
            seed_schema: None,
        }
    }

    /// Go `LogicalCTETable.DeriveStats(_, _, _, reloads)`
    /// (`logical_cte_table.go:64`): the seed's profile, adopted whole.
    ///
    /// There is no arithmetic: this operator READS the storage the producing
    /// CTE wrote, so its profile IS the seed's. `None` means the seed has not
    /// been derived yet, which is Go's nil `SeedStat` and would set nil stats.
    pub fn derive_stats(&mut self, _reloads: &[bool]) -> Option<(StatsInfo, bool)> {
        // GO's LogicalCTETable stores `p.SeedStat` BY POINTER and SetStats
        // re-reads it on every derive: the consumers share the seed's stats
        // object, so they observe the seed's current row count even when the
        // seed's subtree derives after them. Caching the first read left the
        // consumers at the initial one-row seed_stat forever (q30's CTE
        // showed 1.00 while go showed the seed's real 603125.46).
        let stats = self.seed_stat.as_ref()?.read().unwrap().clone();
        self.base.base.set_stats(Some(stats.clone()));
        Some((stats, true))
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            seed_stat: self.seed_stat.clone(),
            name: self.name.clone(),
            id_for_storage: self.id_for_storage,
            seed_schema: self.seed_schema.clone(),
        }
    }
}

/// Go `logicalop.GetHasTiFlash(lp)` (`logical_plans_misc.go:128`): the
/// `hasTiFlash` bit `PreparePossibleProperties` left on a plan's base.
///
/// Go returns false for a nil plan; `None` is that nil.
#[must_use]
pub fn get_has_tiflash(plan: Option<&LogicalPlan>) -> bool {
    plan.is_some_and(|plan| plan.base().has_tiflash())
}

/// Go `RecheckCTE` (`recheck_cte.go:17`): "fills the IsOuterMostCTE field for
/// CTEs. It's a temp solution to before we fully use the Sequence to optimize
/// the CTEs. This func checks whether the CTE is referenced only by the main
/// query or not."
///
/// `LogicalCTE::predicate_push_down` refuses to record predicates for a
/// non-outermost CTE, so a class whose flag was never filled silently loses
/// every consumer predicate (q1's seed never saw `not(isnull(sr_store_sk))`).
pub fn recheck_cte(plan: &mut LogicalPlan) {
    let mut visited = std::collections::HashSet::new();
    find_ctes(plan, &mut visited, true);
}

/// Go `findCTEs` (`recheck_cte.go:27`).
fn find_ctes(
    plan: &mut LogicalPlan,
    visited: &mut std::collections::HashSet<i32>,
    is_root_tree: bool,
) {
    if let LogicalPlan::CTE(op) = plan {
        let Some(class) = op.cte.clone() else {
            return;
        };
        {
            let mut class = class.write().unwrap();
            if !is_root_tree {
                // Go `recheck_cte.go:39`: "Set it to false since it's
                // referenced by other CTEs."
                class.is_outer_most_cte = false;
            }
            if !visited.insert(class.id_for_storage) {
                return;
            }
            // Go `recheck_cte.go:45`: "Set it when we meet it first time."
            class.is_outer_most_cte = is_root_tree;
        }
        // Go descends into the seed (and the recursive part, when present)
        // with `isRootTree = false` on the first visit only. The seed is a
        // separate tree root here, so the walk goes through the class.
        let mut seed = class.write().unwrap().seed_part_logical_plan.take();
        if let Some(seed) = seed.as_deref_mut() {
            find_ctes(seed, visited, false);
        }
        class.write().unwrap().seed_part_logical_plan = seed;
        let mut recursive = class.write().unwrap().recursive_part_logical_plan.take();
        if let Some(recursive) = recursive.as_deref_mut() {
            find_ctes(recursive, visited, false);
        }
        class.write().unwrap().recursive_part_logical_plan = recursive;
        return;
    }
    for child in plan.base_mut().children_mut() {
        find_ctes(child, visited, is_root_tree);
    }
}

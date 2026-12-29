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

//! Go `pkg/planner/core/operator/logicalop/logical_selection.go`:
//! `LogicalSelection`, a `WHERE`/`HAVING` filter over a single child.
//!
//! SEED of `pkg/planner/core`: the operator's own state and its
//! dependency-closed member bodies land here. The bodies that Go writes
//! against the session (`SCtx()`), the rule utilities
//! (`ruleutil.ApplyPredicateSimplification`), or operators this batch does not
//! port (`LogicalWindow`, `LogicalTopN`) are named at their call sites.

use tidb_expr::column::Column;
use tidb_expr::expression::{CorrelatedColumn, Expression};
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{columns_of, extract_cor_columns};

use tidb_funcdep::FdSet;
use crate::functional_dependencies::{add_condition_facts, schema_columns, FdExtractionContext};
use crate::LogicalPlan;
use crate::BaseLogicalPlan;
use tidb_planner_property::stats_info::StatsInfo;

pub use tidb_planner_core_cost::SELECTION_FACTOR;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;

/// Go `logicalop.LogicalSelection` (`logical_selection.go:38`).
#[derive(Clone, Debug, Default)]
pub struct LogicalSelection {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `Conditions`: the CNF conjuncts this operator applies.
    ///
    /// The source comment: the `WHERE`/`ON` condition is parsed as one
    /// expression, then split into a list of `AND` conditions.
    pub conditions: Vec<Expression>,
}

impl LogicalSelection {
    /// Go `LogicalSelection.PreparePossibleProperties`: a filter preserves
    /// every order its child can provide.
    pub fn prepare_possible_properties(
        &mut self,
        child: Option<&tidb_planner_core_base::PossiblePropertiesInfo>,
    ) -> tidb_planner_core_base::PossiblePropertiesInfo {
        let Some(child) = child else {
            self.base.set_has_tiflash(false);
            return tidb_planner_core_base::PossiblePropertiesInfo::default();
        };
        self.base.set_has_tiflash(child.has_tiflash);
        child.clone()
    }

    /// Go `LogicalSelection.Init(ctx, qbOffset)` (`logical_selection.go:48`),
    /// whose plan-codec type is `plancodec.TypeSel`.
    #[must_use]
    pub fn new(base: BaseLogicalPlan, conditions: Vec<Expression>) -> Self {
        Self { base, conditions }
    }

    /// Go `plancodec.TypeSel`.
    pub const TYPE: &'static str = "Selection";

    /// Go `LogicalSelection.ExtractCorrelatedCols()`
    /// (`logical_selection.go:253`): every correlated column under every
    /// condition, appended in order and NOT deduplicated.
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        let mut cor_cols = Vec::with_capacity(self.conditions.len());
        for condition in &self.conditions {
            cor_cols.extend(extract_cor_columns(condition));
        }
        cor_cols
    }

    /// Go `LogicalSelection.PullUpConstantPredicates()`
    /// (`logical_selection.go:212`): the conditions that are a comparison
    /// against a constant, which are the ones constant propagation may lift.
    ///
    /// Go's test is `expression.ValidCompareConstantPredicate(evalCtx, pred)`:
    /// a binary comparison with exactly one column and one strict constant.
    /// That predicate is dependency-closed and reproduced by
    /// [`is_valid_compare_constant_predicate`].
    #[must_use]
    pub fn pull_up_constant_predicates(&self) -> Vec<Expression> {
        self.conditions
            .iter()
            // Pull-up copies the predicate, and a Constant may wrap a mutable
            // deferred expression (86e528b330b).
            .filter(|candidate| {
                is_valid_compare_constant_predicate(candidate)
                    && !tidb_expr::expr_util::predicates::is_mutable_effects_expr(candidate)
            })
            .cloned()
            .collect()
    }

    /// Go `splitSetGetVarFunc(filters)` (`logical_selection.go:328`): the
    /// conditions that may cross an operator boundary, and those that may not.
    ///
    /// A `GET_VAR`/`SET_VAR` call is order-sensitive, so it is pinned in place.
    #[must_use]
    pub fn split_set_get_var_func(filters: &[Expression]) -> (Vec<Expression>, Vec<Expression>) {
        let mut can_be_pushed = Vec::with_capacity(filters.len());
        let mut cannot_be_pushed = Vec::with_capacity(filters.len());
        for expr in filters {
            if tidb_expr::evaluator::has_get_set_var_func(expr) {
                cannot_be_pushed.push(expr.clone());
            } else {
                can_be_pushed.push(expr.clone());
            }
        }
        (can_be_pushed, cannot_be_pushed)
    }

    /// Go `LogicalSelection.PruneColumns(parentUsedCols)`'s LOCAL half
    /// (`logical_selection.go:127`): the column set the child must still
    /// produce, which is the parent's plus every column this filter reads.
    ///
    /// The recursion into `children[0]` belongs to the enum-level driver; see
    /// [`crate::LogicalPlan::prune_columns`].
    #[must_use]
    pub fn child_used_cols(&self, mut used: Vec<Column>) -> Vec<Column> {
        used.extend(columns_of(&self.conditions).into_iter().cloned());
        used
    }

    /// Go `LogicalSelection.BuildKeyInfo(selfSchema, childSchema)`
    /// (`logical_selection.go:141`): a filter is at most one row when every
    /// column of some child key is pinned to a constant by an `=` condition.
    ///
    /// Go delegates the final test to `ruleutil.CheckMaxOneRowCond(eqCols,
    /// childSchema[0])`, which checks both `PKOrUK` and `NullableUK` because
    /// ordinary `=` rejects NULL duplicates.
    pub fn build_key_info(&mut self, child_schema: &[std::sync::Arc<Schema>]) {
        if self.base.max_one_row() {
            return;
        }
        let Some(child) = child_schema.first() else {
            return;
        };
        let eq_cols = self.equal_constant_columns();
        let eq_col_ids = eq_cols
            .iter()
            .map(|column| column.unique_id)
            .collect::<std::collections::BTreeSet<_>>();
        self.base
            .set_max_one_row(tidb_planner_core_rule_util::check_max_one_row_cond(&eq_col_ids, child));
    }

    /// The columns this filter equates to a constant or a correlated column,
    /// which is the `eqCols` set Go builds inside `BuildKeyInfo`.
    #[must_use]
    pub fn equal_constant_columns(&self) -> Vec<Column> {
        let mut eq_cols = Vec::new();
        for condition in &self.conditions {
            let Expression::ScalarFunction(function) = condition else {
                continue;
            };
            if function.func_name.lowercase() != "eq" {
                continue;
            }
            let args = function.get_args();
            if args.len() != 2 {
                continue;
            }
            for (i, arg) in args.iter().enumerate() {
                let Expression::Column(column) = arg else {
                    continue;
                };
                let other = &args[1 - i];
                if matches!(
                    other,
                    Expression::Constant(_) | Expression::CorrelatedColumn(_)
                ) {
                    eq_cols.push(column.clone());
                }
                // Go `break`s at the FIRST column argument, so a `col = col`
                // condition contributes nothing.
                break;
            }
        }
        eq_cols
    }

    /// Go `LogicalSelection.DeriveStats(childStats, _, _, reloads)`
    /// (`logical_selection.go:227`): the child's profile scaled by
    /// [`SELECTION_FACTOR`], with the group NDVs dropped.
    ///
    /// Uses the default NDV skew blend for dependency-closed callers. The
    /// recursive planner uses the session-aware entry point below.
    pub fn derive_stats(
        &mut self,
        child_stats: &[StatsInfo],
        reloads: &[bool],
    ) -> Option<(StatsInfo, bool)> {
        self.derive_stats_with_scale_ndv_skew_ratio(
            child_stats,
            reloads,
            tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO,
        )
    }

    /// Go selection Scale uses the current session's NDV skew blend.
    pub fn derive_stats_with_scale_ndv_skew_ratio(
        &mut self,
        child_stats: &[StatsInfo],
        reloads: &[bool],
        skew_ratio: f64,
    ) -> Option<(StatsInfo, bool)> {
        let reload = reloads.len() == 1 && reloads[0];
        if !reload {
            if let Some(existing) = self.base.base.stats_info() {
                return Some((existing.clone(), false));
            }
        }
        let child = &child_stats[0];
        let mut scaled = child.scale(SELECTION_FACTOR, skew_ratio);
        scaled.set_group_ndvs(Vec::new());
        self.base.base.set_stats(Some(scaled.clone()));
        Some((scaled, true))
    }
}

/// Go `expression.ValidCompareConstantPredicate` (`constant_propagation.go`):
/// `[column > | >= | < | <= | = constant]`, either side, whose constant has
/// the column's collation (`ValidCompareConstantPredicateHelper`), or
/// (86e528b330b) `[column IN (constant, ...)]` whose every constant has it
/// (`validInConstantPredicate`).
#[must_use]
pub fn is_valid_compare_constant_predicate(candidate: &Expression) -> bool {
    let Expression::ScalarFunction(function) = candidate else {
        return false;
    };
    let collation = |field_type: Option<&tidb_datatype::FieldType>| field_type.map(|field_type| field_type.collation_name().to_owned());
    let args = function.get_args();
    match function.func_name.lowercase() {
        "in" => {
            let [Expression::Column(column), constants @ ..] = args else {
                return false;
            };
            let column_collation = collation(column.get_static_type());
            !constants.is_empty()
                && constants.iter().all(|arg| {
                    matches!(arg, Expression::Constant(constant) if collation(constant.get_static_type()) == column_collation)
                })
        }
        "gt" | "ge" | "lt" | "le" | "eq" => match args {
            [Expression::Column(column), Expression::Constant(constant)]
            | [Expression::Constant(constant), Expression::Column(column)] => {
                collation(column.get_static_type()) == collation(constant.get_static_type())
            }
            _ => false,
        },
        _ => false,
    }
}

impl LogicalSelection {
    /// Go `LogicalSelection.ExtractFD` (`logical_selection.go`).
    pub(crate) fn extract_fd(&self, ctx: &mut FdExtractionContext<'_>) -> FdSet {
        let mut fds = self.base.extract_fd(ctx);
        // "join's schema will miss t2.a while join.full schema has": Go
        // indexes `p.Children()[0]` before it asserts the join.
        let output = match &self.base.children()[0] {
            LogicalPlan::Join(join) if join.full_schema.is_some() => schema_columns(join.full_schema.as_ref()),
            _ => schema_columns(self.base.schema_or_child_schema().map(|schema| &**schema)),
        };
        add_condition_facts(ctx, &mut fds, &self.conditions);
        fds.project_cols(&output);
        fds
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            conditions: self.conditions.clone(),
        }
    }
}

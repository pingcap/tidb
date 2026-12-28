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

//! Go `pkg/planner/core/operator/logicalop/logical_join.go`: `LogicalJoin`,
//! the two-child operator that carries the whole `ON`/`USING` condition
//! classification.
//!
//! SEED of `pkg/planner/core`: the operator state, its condition
//! classification (`ExtractOnCondition`, `AttachOnConds`, `AppendJoinConds`),
//! its key derivation, its statistics, and its column bookkeeping land here.
//! The reorder rules, the hint resolution against `utilhint.PlanHints`, the
//! outer-join simplification, and the functional-dependency derivation do not;
//! each is named at its call site.
//!
//! # Narrowings, by name
//!
//! * `HintInfo` / `InternalHintInfo` are `*utilhint.PlanHints`, which is not
//!   transcreated. The DECISIONS those hints produce are kept as the
//!   [`LogicalJoin::prefer_join_type`] bit set and the order flags, so
//!   `PreferAny` works; `SetPreferredJoinTypeAndOrder` does not.
//! * `allJoinLeaf` is rebuilt by `PredicatePushDown` on every call from the
//!   subtree; it is a cache of a walk, not state, so it is not a field here.
//! * `DefaultValues []types.Datum` is kept, since aggregation push-down writes
//!   it and physical join reads it.

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_datatype::{Datum, FieldName, FieldTypeFlags};
use tidb_expr::column::Column;
use tidb_expr::expr_util::extract::is_col_op_col;
use tidb_expr::expr_util::normal_form::expr_from_schema;
use tidb_expr::expr_util::normal_form::{
    derive_relaxed_filters_from_dnf, extract_filters_from_dn_fs,
};
use tidb_expr::expr_util::predicates::{is_immutable_func, is_mutable_effects_expr};
use tidb_expr::expr_util::push_not::push_down_not;
use tidb_expr::expr_util::substitute::{build_not_null_expr, column_substitute_all, SubstituteOptions};
use tidb_expr::expression::{is_null_rejected, CorrelatedColumn, Expression};
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{column_refs, extract_columns, extract_cor_columns};

use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_util::join_hint_flags::REWRITE_SEMI_JOIN;
use tidb_planner_cascades_base::{new_hash_equaler, Hasher};
use tidb_expr::scalar_funcs_2_exprs;
use tidb_funcdep::{FdSet, OuterJoinOptions};
use tidb_intset::FastIntSet;
use tidb_planner_util::funcdep_misc::{extract_constant_cols, extract_equivalence_cols, extract_not_null_from_conds};
use crate::functional_dependencies::{add_condition_facts, schema_columns, FdExtractionContext};
use crate::schema_producer;
use crate::aggregation::build_distinct_for_schema;
use crate::selection::SELECTION_FACTOR;
use crate::{BaseLogicalPlan, LogicalPlan};
use tidb_planner_core_base::PossiblePropertiesInfo;
use tidb_planner_property::stats_info::StatsInfo;

/// Go `logicalop.LogicalJoin` (`logical_join.go:45`).
#[derive(Clone, Debug)]
pub struct LogicalJoin {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `base.JoinType`.
    pub join_type: LogicalJoinType,
    /// Go `Reordered`.
    pub reordered: bool,
    /// Go `StraightJoin`.
    pub straight_join: bool,
    /// Go `PreferJoinType`: the resolved algorithm-hint bit set.
    pub prefer_join_type: u32,
    /// Go `PreferJoinOrder`.
    pub prefer_join_order: bool,
    /// Go `InternalPreferJoinOrder`.
    pub internal_prefer_join_order: bool,
    /// Go `HintInfo`.
    pub hint_info: Option<Arc<tidb_planner_util::misc::JoinHints>>,
    /// Go `InternalHintInfo`.
    pub internal_hint_info: Option<Arc<tidb_planner_util::misc::JoinHints>>,
    /// Go `LeftPreferJoinType`.
    pub left_prefer_join_type: u32,
    /// Go `RightPreferJoinType`.
    pub right_prefer_join_type: u32,
    /// Go `EqualConditions`: `col = col` across the two children, which is
    /// what a hash or merge join keys on. Kept as [`ScalarFunction`] exactly
    /// as Go does, so a join key never has to be re-proved.
    pub equal_conditions: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// Go `NAEQConditions`: null-aware equal conditions, for null-aware semi
    /// joins.
    pub na_eq_conditions: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// Go `LeftConditions`: conditions over the left child alone.
    pub left_conditions: Vec<Expression>,
    /// Go `RightConditions`.
    pub right_conditions: Vec<Expression>,
    /// Go `OtherConditions`: everything that spans both children.
    pub other_conditions: Vec<Expression>,
    /// Go `LeftProperties`, filled by `PreparePossibleProperties`.
    pub left_properties: Vec<Vec<Column>>,
    /// Go `RightProperties`.
    pub right_properties: Vec<Vec<Column>>,
    /// Go `DefaultValues`: the inner row an outer join emits when nothing
    /// matched. Empty means "a slice of NULL", which is Go's nil.
    pub default_values: Vec<Datum>,
    /// Go `FullSchema`: every column the join CAN output, ordered
    /// `[outer..., inner...]`, including the `USING`/`NATURAL` redundant ones
    /// that `Schema()` hides.
    pub full_schema: Option<Schema>,
    /// Go `FullNames`.
    pub full_names: Vec<FieldName>,
    /// Go `RedundantColsToOutputIdx`: a redundant column's `UniqueID` to the
    /// canonical visible output position. Built once and then immutable.
    pub redundant_cols_to_output_idx: BTreeMap<i64, usize>,
    /// Go `PreferCorrelate`: marks an IN or NOT IN join for conversion to a
    /// correlated Apply.
    pub prefer_correlate: bool,
    /// Go `CanTreatUnknownAsFalse`: `CorrelateSolver` may treat an IN result
    /// of UNKNOWN as FALSE, which preserves the rows that pass the filter.
    pub can_treat_unknown_as_false: bool,
    /// Go `EqualCondOutCnt`: the estimated row count after `EqualConditions`.
    pub equal_cond_out_cnt: f64,
    /// Whether `OuterJoinToSemiJoin` built this anti-semi join, which keeps
    /// the outer join's unscaled estimate.
    pub preserved_side_unscaled: bool,
    /// Go `FromDecorrelatedApply`.
    pub from_decorrelated_apply: bool,
}

impl Default for LogicalJoin {
    fn default() -> Self {
        Self {
            base: BaseLogicalPlan::default(),
            join_type: LogicalJoinType::Inner,
            reordered: false,
            straight_join: false,
            prefer_join_type: 0,
            prefer_join_order: false,
            internal_prefer_join_order: false,
            hint_info: None,
            internal_hint_info: None,
            left_prefer_join_type: 0,
            right_prefer_join_type: 0,
            equal_conditions: Vec::new(),
            na_eq_conditions: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            left_properties: Vec::new(),
            right_properties: Vec::new(),
            default_values: Vec::new(),
            full_schema: None,
            full_names: Vec::new(),
            redundant_cols_to_output_idx: BTreeMap::new(),
            prefer_correlate: false,
            can_treat_unknown_as_false: false,
            equal_cond_out_cnt: 0.0,
            preserved_side_unscaled: false,
            from_decorrelated_apply: false,
        }
    }
}

/// Go `LogicalJoin.PredicatePushDown`'s four locals, as
/// [`LogicalJoin::predicate_push_down_local`] hands them to the driver.
#[derive(Clone, Debug, Default)]
pub struct JoinPredicatePushDown {
    /// Go's `ret`: what stays ABOVE the join.
    pub ret: Vec<Expression>,
    /// Go's `leftCond`: what the LEFT child is asked to push.
    pub left_cond: Vec<Expression>,
    /// Go's `rightCond`: what the RIGHT child is asked to push.
    pub right_cond: Vec<Expression>,
    /// The condition list Go hands to `Conds2TableDual` at this point, when it
    /// calls it at all. `None` means Go does not test for a dual here.
    pub dual_conditions: Option<Vec<Expression>>,
}

/// Go `expression.ScalarFuncs2Exprs(funcs)`.
fn scalar_funcs_to_exprs(funcs: &[tidb_expr::expression::SharedScalarFunction]) -> Vec<Expression> {
    funcs
        .iter()
        .cloned()
        .map(Expression::ScalarFunction)
        .collect()
}

/// Go `expression.RemoveDupExprs(exprs)`: keep the first of each distinct
/// `HashCode`.
fn remove_dup_exprs(exprs: Vec<Expression>) -> Vec<Expression> {
    let mut seen: Vec<Vec<u8>> = Vec::with_capacity(exprs.len());
    let mut kept = Vec::with_capacity(exprs.len());
    for mut expr in exprs {
        let code = expr.hash_code().to_vec();
        if seen.iter().any(|other| other == &code) {
            continue;
        }
        seen.push(code);
        kept.push(expr);
    }
    kept
}

/// The four condition buckets `ExtractOnCondition` sorts an `ON` clause into,
/// in Go's return order.
#[derive(Clone, Debug, Default)]
pub struct OnConditionSplit {
    /// Go `eqCond`.
    pub equal: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// Go `leftCond`.
    pub left: Vec<Expression>,
    /// Go `rightCond`.
    pub right: Vec<Expression>,
    /// Go `otherCond`.
    pub other: Vec<Expression>,
}

/// Go `planCanResolveUsedCol` (`logical_join.go:1232`): whether `plan` can
/// produce `column`, seeing through unary wrappers and into the `FullSchema`
/// of a USING/NATURAL join, whose merged columns the visible schema hides.
///
/// Go's `LogicalUnionScan` and `LogicalLock` have no schema of their own, so
/// their child answers for them.
fn plan_can_resolve_used_col(plan: &LogicalPlan, column: &Column) -> bool {
    let mut current = plan;
    loop {
        if current.schema().is_some_and(|schema| schema.contains(column)) {
            return true;
        }
        match current {
            LogicalPlan::Selection(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::TopN(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::MaxOneRow(_)
            | LogicalPlan::UnionScan(_)
            | LogicalPlan::Lock(_) => match current.children().first() {
                Some(child) => current = child,
                None => return false,
            },
            LogicalPlan::Apply(_) => {
                return current.children().iter().any(|child| plan_can_resolve_used_col(child, column));
            }
            LogicalPlan::Join(join) => {
                return join.full_schema.as_ref().is_some_and(|schema| schema.contains(column));
            }
            _ => return false,
        }
    }
}

/// Go `ExposeOuterHandle`: passes the outer row handle through projections. It
/// can restore pruned scan columns, refresh index coverage and extend
/// projections in place, so a caller that needs the original output keeps its
/// schema and names first. `None` if it cannot preserve row identity across
/// repeated index lookups.
pub fn expose_outer_handle(plan: &mut LogicalPlan, opt_prefix_index_single_scan: bool) -> Option<Vec<Column>> {
    fn expose(plan: &mut LogicalPlan, opt_prefix_index_single_scan: bool) -> Option<Vec<Column>> {
        match plan {
            LogicalPlan::DataSource(source) => source.expose_integer_handle(opt_prefix_index_single_scan),
            LogicalPlan::Selection(_) | LogicalPlan::UnionScan(_) => {
                expose(&mut plan.base_mut().children_mut()[0], opt_prefix_index_single_scan)
            }
            LogicalPlan::Projection(projection) => {
                let keys = expose(&mut projection.base.children_mut()[0], opt_prefix_index_single_scan)?;
                projection.project_handle_columns(keys)
            }
            _ => None,
        }
    }
    if can_join_before_dedup(plan) {
        expose(plan, opt_prefix_index_single_scan)
    } else {
        None
    }
}

/// Go `canJoinBeforeDedup`: joining before grouping can repeat evaluations on
/// either side, so this fallback is limited to immutable single-table reads,
/// which reordering cannot turn into a cross join.
fn can_join_before_dedup(plan: &LogicalPlan) -> bool {
    let immutable = |exprs: &[Expression]| exprs.iter().all(is_immutable_func);
    let reads_immutably = match plan {
        LogicalPlan::DataSource(source) => {
            return !source.is_cluster_table && source.sample_info.is_none() && immutable(&source.all_conds);
        }
        LogicalPlan::Projection(projection) => !projection.proj4_expand && immutable(&projection.exprs),
        LogicalPlan::Selection(selection) => immutable(&selection.conditions),
        LogicalPlan::UnionScan(union_scan) => immutable(&union_scan.conditions),
        _ => false,
    };
    reads_immutably && can_join_before_dedup(&plan.children()[0])
}

/// Go `CanDeduplicateJoinKey`: whether grouping the right operand of `eq`
/// preserves its join equality semantics. Finer groups can duplicate outer
/// rows, while coarser groups can discard the only matching representative.
#[must_use]
pub fn can_deduplicate_join_key(eq: &tidb_expr::scalar_function::ScalarFunction, inner: &LogicalPlan) -> bool {
    use tidb_datatype::{EvalType, FieldTypeCode};
    let key = &eq.args[1];
    let (Some(left_type), Some(key_type)) = (eq.args[0].static_type(), key.static_type()) else {
        return false;
    };
    // ENUM/SET labels can compare differently from their stored ordinals.
    // BIT and YEAR lookups also require the probe to fit the column's
    // domain.
    for tp in [left_type, key_type] {
        match tp.code() {
            FieldTypeCode::Enum | FieldTypeCode::Set => return false,
            FieldTypeCode::Bit | FieldTypeCode::Year
                if left_type.code() != key_type.code() || left_type.flen() != key_type.flen() =>
            {
                return false;
            }
            _ => {}
        }
    }
    match key_type.eval_type() {
        // Equal JSON numbers or vector elements with opposite signed zeros
        // can have distinct group keys.
        EvalType::Json | EvalType::VectorFloat32 => return false,
        // Only deduplicate DECIMALs read directly from storage, where all
        // values of the column have the same scale.
        EvalType::Decimal => {
            // A SELECT projection preserves the unique ID of a plain
            // column reference.
            let source = match inner {
                LogicalPlan::Projection(_) => &inner.children()[0],
                other => other,
            };
            let (LogicalPlan::DataSource(_), Expression::Column(key)) = (source, key) else {
                return false;
            };
            if key.virtual_expr.is_some() || !source.schema_or_empty().contains(key) {
                return false;
            }
        }
        EvalType::String => {
            let comparison = eq.derived_collation().name();
            // Some collators compare malformed strings equal despite
            // different sort keys.
            if !tidb_datatype::compatible_collate(key_type.collation_name(), comparison)
                || (tidb_datatype::new_collation_enabled()
                    && !tidb_datatype::is_bin_collation(comparison))
            {
                return false;
            }
        }
        _ => {}
    }
    true
}

/// Go `LogicalJoin.GetNAJoinKeys()`: the left and right column of each
/// null-aware condition. Go copies them into the physical join's
/// `LeftNAJoinKeys`/`RightNAJoinKeys`; here both joins read their conditions.
#[must_use]
pub fn get_na_join_keys(na_eq_conditions: &[tidb_expr::expression::SharedScalarFunction]) -> (Vec<Column>, Vec<Column>) {
    na_eq_conditions
        .iter()
        .filter_map(|condition| is_col_op_col(condition))
        .map(|(left, right)| (left.clone(), right.clone()))
        .unzip()
}

impl LogicalJoin {
    /// Go `plancodec.TypeJoin`.
    pub const TYPE: &'static str = "Join";

    /// Go `LogicalJoin.Init(ctx, offset)` (`logical_join.go:119`).
    #[must_use]
    pub fn new(base: BaseLogicalPlan, join_type: LogicalJoinType) -> Self {
        Self {
            base,
            join_type,
            ..Self::default()
        }
    }

    /// Go `LogicalJoin.IsNAAJ()` (`logical_join.go:784`): a null-aware
    /// anti/semi join, i.e. one with null-aware equal conditions.
    #[must_use]
    pub fn is_naaj(&self) -> bool {
        !self.na_eq_conditions.is_empty()
    }

    /// Go `LogicalJoin.PreferAny(joinFlags...)` (`logical_join.go:1384`).
    #[must_use]
    pub fn prefer_any(&self, join_flags: &[u32]) -> bool {
        join_flags
            .iter()
            .any(|flag| self.prefer_join_type & flag > 0)
    }

    /// Go `LogicalJoin.ExplainInfo()` (`logical_join.go:127`): the join type
    /// followed by each non-empty condition bucket.
    ///
    /// # Blocked
    ///
    /// Go renders the three non-equal buckets with
    /// `expression.SortedExplainExpressionList(evalCtx, conds)`, which needs an
    /// `EvalContext` to call `Expression.StringWithCtx`; neither exists in this
    /// crate. Only the dependency-closed prefix is produced, and the presence
    /// of each bucket is reported by its COUNT so the string is never silently
    /// missing a condition.
    #[must_use]
    pub fn explain_info(&self) -> String {
        let mut buffer = String::from(self.join_type.string());
        for (label, count) in [
            ("equal", self.equal_conditions.len()),
            ("left cond", self.left_conditions.len()),
            ("right cond", self.right_conditions.len()),
            ("other cond", self.other_conditions.len()),
        ] {
            if count > 0 {
                buffer.push_str(&format!(", {label}:{count} exprs"));
            }
        }
        buffer
    }

    /// Go `LogicalJoin.ExtractCorrelatedCols()` (`logical_join.go:675`): every
    /// correlated column across all four buckets, in Go's order.
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        let mut cor_cols = Vec::new();
        for function in &self.equal_conditions {
            cor_cols.extend(extract_cor_columns(&Expression::ScalarFunction(
                function.clone().into(),
            )));
        }
        for bucket in [
            &self.left_conditions,
            &self.right_conditions,
            &self.other_conditions,
        ] {
            for cond in bucket {
                cor_cols.extend(extract_cor_columns(cond));
            }
        }
        cor_cols
    }

    /// Go `LogicalJoin.GetJoinKeys()` (`logical_join.go:1011`): the left and
    /// right key columns of every equal condition, plus which are `<=>`.
    #[must_use]
    pub fn get_join_keys(&self) -> (Vec<Column>, Vec<Column>, Vec<bool>, bool) {
        let mut left_keys = Vec::with_capacity(self.equal_conditions.len());
        let mut right_keys = Vec::with_capacity(self.equal_conditions.len());
        let mut is_null_eq = Vec::with_capacity(self.equal_conditions.len());
        let mut has_null_eq = false;
        for function in &self.equal_conditions {
            let Some((left, right)) = is_col_op_col(function) else {
                continue;
            };
            left_keys.push(left.clone());
            right_keys.push(right.clone());
            let null_eq = function.func_name.lowercase() == "nulleq";
            is_null_eq.push(null_eq);
            has_null_eq = has_null_eq || null_eq;
        }
        (left_keys, right_keys, is_null_eq, has_null_eq)
    }

    /// Go `LogicalJoin.ExtractJoinKeys(childIdx)` (`logical_join.go:1203`):
    /// one child's key columns, as a schema.
    #[must_use]
    pub fn extract_join_keys(&self, child_idx: usize) -> Schema {
        let columns = self
            .equal_conditions
            .iter()
            .filter_map(|function| match function.get_args().get(child_idx) {
                Some(Expression::Column(column)) => Some(column.clone()),
                _ => None,
            })
            .collect();
        Schema::new(columns)
    }

    /// Go `LogicalJoin.AppendJoinConds(eq, left, right, other)`
    /// (`logical_join.go:1148`): the new conditions go in FRONT of the
    /// existing ones in every bucket.
    pub fn append_join_conds(&mut self, split: OnConditionSplit) {
        prepend(&mut self.equal_conditions, split.equal);
        prepend(&mut self.left_conditions, split.left);
        prepend(&mut self.right_conditions, split.right);
        prepend(&mut self.other_conditions, split.other);
    }

    /// Go `LogicalJoin.Decorrelate(schema)`: the correlated columns `schema`
    /// answers become its columns in every condition but the NAEQ ones.
    pub fn decorrelate(&mut self, schema: &Schema) {
        for condition in self
            .left_conditions
            .iter_mut()
            .chain(&mut self.right_conditions)
            .chain(&mut self.other_conditions)
        {
            *condition = condition.decorrelate(Some(schema));
        }
        for condition in &mut self.equal_conditions {
            if let Expression::ScalarFunction(function) =
                Expression::ScalarFunction(condition.clone()).decorrelate(Some(schema))
            {
                *condition = function;
            }
        }
    }

    /// Go `LogicalJoin.ColumnSubstituteAll(schema, exprs)`: every condition but
    /// the NAEQ ones reads `exprs` in place of `schema`'s columns, or, where one
    /// cannot, none changes and the answer is `true` (Go's `hasFail`). An
    /// equality that no longer compares two columns, or that one child answers
    /// alone, leaves the equal conditions.
    ///
    /// `schema` is the right child's, whose operator is about to be lifted out;
    /// `left_schema` is the left child's.
    pub fn column_substitute_all(
        &mut self,
        schema: &Schema,
        exprs: &[Expression],
        left_schema: &Schema,
        opts: &SubstituteOptions<'_>,
    ) -> bool {
        let substitute = |condition: &Expression| {
            let (has_fail, replaced) = column_substitute_all(condition, schema, exprs, opts);
            (!has_fail).then_some(replaced)
        };
        let all = |conditions: &[Expression]| conditions.iter().map(&substitute).collect::<Option<Vec<_>>>();
        let equal = |condition: &tidb_expr::expression::SharedScalarFunction| {
            match substitute(&Expression::ScalarFunction(condition.clone()))? {
                Expression::ScalarFunction(function) => Some(function),
                _ => None,
            }
        };
        let (Some(left), Some(right), Some(other), Some(equals)) = (
            all(&self.left_conditions),
            all(&self.right_conditions),
            all(&self.other_conditions),
            self.equal_conditions.iter().map(equal).collect::<Option<Vec<_>>>(),
        ) else {
            return true;
        };
        self.left_conditions = left;
        self.right_conditions = right;
        self.other_conditions = other;
        self.equal_conditions.clear();
        // Go walks the equal conditions from the last to the first, so those that
        // move are appended in that order.
        for condition in equals.into_iter().rev() {
            let is_col_op_col = is_col_op_col(&condition).is_some();
            let expression = Expression::ScalarFunction(condition.clone());
            if expr_from_schema(&expression, left_schema) {
                self.left_conditions.push(expression);
            } else if expr_from_schema(&expression, schema) {
                self.right_conditions.push(expression);
            } else if !is_col_op_col {
                self.other_conditions.push(expression);
            } else {
                self.equal_conditions.push(condition);
            }
        }
        self.equal_conditions.reverse();
        false
    }

    /// Go `LogicalJoin.AttachOnConds(onConds)` (`logical_join.go:1142`):
    /// classify an `ON` clause against the two children's schemas and prepend
    /// the result.
    ///
    /// Go reads the schemas from `p.Children()`; the children live on the base
    /// and their schemas are passed in, so this method does not have to walk
    /// the tree.
    pub fn attach_on_conds(
        &mut self,
        on_conds: &[Expression],
        left_schema: &Schema,
        right_schema: &Schema,
        opts: &SubstituteOptions<'_>,
    ) {
        let split =
            self.extract_on_condition(on_conds, left_schema, right_schema, false, false, opts);
        self.append_join_conds(split);
    }

    /// Go `LogicalJoin.ExtractOnCondition(conditions, leftSchema, rightSchema,
    /// deriveLeft, deriveRight)` (`logical_join.go:1448`).
    ///
    /// The classification, in the source's order:
    /// 1. an `=` rewritten from `IN (subq)` goes to `other`, so the join stays
    ///    "empty aware" — see the source comment and TiDB PR #9051;
    /// 2. a `col op col` spanning the two children becomes an EQUAL condition
    ///    when the operator is `=` or `<=>`, and derives a not-null filter on
    ///    each side that `deriveLeft`/`deriveRight` asks for and that the
    ///    predicate rejects nulls on;
    /// 3. a condition with NO columns is routed by
    ///    [`Self::push_down_const_expr`], unless it has mutable effects;
    /// 4. a condition whose columns all come from one side goes to that side;
    /// 5. anything else goes to `other`, optionally relaxed to a per-side
    ///    superset through `DeriveRelaxedFiltersFromDNF`.
    ///
    /// # Narrowing
    ///
    /// Go rebuilds the equal condition with
    /// `expression.NewFunctionInternal(ctx, name, TypeTiny, arg0, arg1)` so the
    /// left argument is always the LEFT child's column. That rebuild is done
    /// through `opts.builder`; if the builder refuses, the original condition
    /// is classified into `other` rather than dropped.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    /// Go `DeriveOtherConditions` (`logical_join.go:2164`): scan the join's
    /// OWN `OtherConditions` -- the ON-clause leftovers that build time
    /// classified with the derive flags off -- and derive per-child pushed
    /// conditions for every side the caller names: the per-side DNF
    /// relaxation plus, for a col-op-col condition whose null-rejection the
    /// side's schema implies, `not(isnull(col))`. Outer-semi joins skip the
    /// not-null half on the right: the `in (subq)` rewrite parks its
    /// column-equal condition there and deriving would break it (#9051).
    fn derive_other_conditions(
        &self,
        left_schema: &Schema,
        right_schema: &Schema,
        derive_left: bool,
        derive_right: bool,
        opts: &SubstituteOptions<'_>,
    ) -> (Vec<Expression>, Vec<Expression>) {
        let is_outer_semi = matches!(
            self.join_type,
            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
        );
        let mut left_cond = Vec::new();
        let mut right_cond = Vec::new();
        for expr in &self.other_conditions {
            if is_mutable_effects_expr(expr) {
                continue;
            }
            if derive_left {
                if let Some(relaxed) = derive_relaxed_filters_from_dnf(expr, left_schema) {
                    left_cond.push(relaxed);
                }
                if let Some(not_null) = derive_not_null_for_schema(expr, left_schema, opts) {
                    left_cond.push(not_null);
                }
            }
            if derive_right {
                if let Some(relaxed) = derive_relaxed_filters_from_dnf(expr, right_schema) {
                    right_cond.push(relaxed);
                }
                if !is_outer_semi {
                    if let Some(not_null) = derive_not_null_for_schema(expr, right_schema, opts) {
                        right_cond.push(not_null);
                    }
                }
            }
        }
        (left_cond, right_cond)
    }

    /// Go `LogicalJoin.ExtractOnCondition`: splits `conditions` into equal,
    /// left, right and other conditions over the two children's schemas.
    pub fn extract_on_condition(
        &mut self,
        conditions: &[Expression],
        left_schema: &Schema,
        right_schema: &Schema,
        derive_left: bool,
        derive_right: bool,
        opts: &SubstituteOptions<'_>,
    ) -> OnConditionSplit {
        let mut split = OnConditionSplit::default();
        for expr in conditions {
            if is_eq_cond_from_in(expr) {
                split.other.push(expr.clone());
                continue;
            }
            if let Expression::ScalarFunction(binop) = expr {
                if binop.get_args().len() == 2 {
                    if let Some((arg0, arg1)) = is_col_op_col(binop) {
                        let (mut arg0, mut arg1) = (arg0.clone(), arg1.clone());
                        let mut left_col = left_schema.retrieve_column(&arg0).cloned();
                        let mut right_col = right_schema.retrieve_column(&arg1).cloned();
                        if left_col.is_none() || right_col.is_none() {
                            left_col = left_schema.retrieve_column(&arg1).cloned();
                            right_col = right_schema.retrieve_column(&arg0).cloned();
                            std::mem::swap(&mut arg0, &mut arg1);
                        }
                        if let (Some(left_col), Some(right_col)) = (left_col, right_col) {
                            if derive_left {
                                if let Some(cond) =
                                    derive_not_null(&left_col, left_schema, expr, opts)
                                {
                                    split.left.push(cond);
                                }
                            }
                            if derive_right {
                                if let Some(cond) =
                                    derive_not_null(&right_col, right_schema, expr, opts)
                                {
                                    split.right.push(cond);
                                }
                            }
                            let name = binop.func_name.lowercase();
                            if name == "eq" || name == "nulleq" {
                                if let Ok(Expression::ScalarFunction(rebuilt)) =
                                    opts.builder.new_function(
                                        name,
                                        Some(tidb_datatype::FieldType::parser(
                                            tidb_datatype::FieldTypeCode::Tiny,
                                        )),
                                        vec![Expression::Column(arg0), Expression::Column(arg1)],
                                    )
                                {
                                    split.equal.push(rebuilt);
                                } else {
                                    split.other.push(expr.clone());
                                }
                                continue;
                            }
                        }
                    }
                }
            }
            let columns = extract_columns(expr);
            if columns.is_empty() {
                if is_mutable_effects_expr(expr) {
                    split.other.push(expr.clone());
                    continue;
                }
                self.push_down_const_expr(
                    expr,
                    &mut split.left,
                    &mut split.right,
                    derive_left || derive_right,
                );
                continue;
            }
            if is_mutable_effects_expr(expr) {
                split.other.push(expr.clone());
                continue;
            }
            let all_from_left = columns.iter().all(|column| left_schema.contains(column));
            let all_from_right = columns.iter().all(|column| right_schema.contains(column));
            if all_from_right {
                split.right.push(expr.clone());
            } else if all_from_left {
                split.left.push(expr.clone());
            } else {
                if derive_left {
                    if let Some(relaxed) = derive_relaxed_filters_from_dnf(expr, left_schema) {
                        split.left.push(relaxed);
                    }
                }
                if derive_right {
                    if let Some(relaxed) = derive_relaxed_filters_from_dnf(expr, right_schema) {
                        split.right.push(relaxed);
                    }
                }
                split.other.push(expr.clone());
            }
        }
        split
    }

    /// Go `LogicalJoin.pushDownConstExpr(expr, leftCond, rightCond,
    /// filterCond)` (`logical_join.go:1555`).
    ///
    /// A column-free condition from a FILTER (`filter_cond`) may go to the
    /// preserved side; one from the `ON` clause may only go to the side that
    /// nulls can be manufactured for. The two writes into
    /// `self.right_conditions` / `self.left_conditions` are Go's, and they are
    /// what lets the condition keep travelling downward later.
    pub fn push_down_const_expr(
        &mut self,
        expr: &Expression,
        left_cond: &mut Vec<Expression>,
        right_cond: &mut Vec<Expression>,
        filter_cond: bool,
    ) {
        match self.join_type {
            LogicalJoinType::LeftOuter
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiLeftOuterSemi => {
                if filter_cond {
                    left_cond.push(expr.clone());
                    self.right_conditions.push(expr.clone());
                } else {
                    right_cond.push(expr.clone());
                }
            }
            LogicalJoinType::RightOuter => {
                if filter_cond {
                    right_cond.push(expr.clone());
                    self.left_conditions.push(expr.clone());
                } else {
                    left_cond.push(expr.clone());
                }
            }
            LogicalJoinType::Semi | LogicalJoinType::Inner => {
                left_cond.push(expr.clone());
                right_cond.push(expr.clone());
            }
            LogicalJoinType::AntiSemi => {
                if filter_cond {
                    left_cond.push(expr.clone());
                }
                right_cond.push(expr.clone());
            }
            // Go master: "Keep constant predicates as join filters on both
            // sides."
            LogicalJoinType::FullOuter => {
                left_cond.push(expr.clone());
                right_cond.push(expr.clone());
            }
        }
    }

    /// Go `simplifyOuterJoin(p, predicates)` (`logical_join.go:306`): a
    /// WHERE predicate that is null-rejecting on the INNER side of a left or
    /// right outer join makes the null-extended rows impossible, so the join
    /// becomes an inner join. Go runs this at the top of
    /// `LogicalJoin.PredicatePushDown`, before the per-join-type attribution,
    /// which is what lets the converted inner join absorb the predicate
    /// instead of leaving a Selection above it.
    ///
    /// The predicate that references ONLY the outer side is skipped: it cannot
    /// reject the null-extended inner rows.
    fn simplify_outer_join(
        join: &mut Self,
        predicates: &[Expression],
        left_schema: &Schema,
        right_schema: &Schema,
        builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
    ) {
        if !matches!(
            join.join_type,
            LogicalJoinType::LeftOuter
                | LogicalJoinType::RightOuter
                | LogicalJoinType::FullOuter
                | LogicalJoinType::Inner
        ) {
            return;
        }
        if join.join_type == LogicalJoinType::FullOuter {
            join.join_type = Self::simplify_full_outer_join(predicates, left_schema, right_schema, builder);
            return;
        }
        if join.join_type == LogicalJoinType::Inner {
            return;
        }
        let (inner_schema, outer_schema) = match join.join_type {
            LogicalJoinType::LeftOuter => (right_schema, left_schema),
            LogicalJoinType::RightOuter => (left_schema, right_schema),
            _ => return,
        };
        let inner_ids: Vec<i64> = inner_schema
            .columns
            .iter()
            .map(|column| column.unique_id)
            .collect();
        for predicate in predicates {
            if expr_from_schema(predicate, outer_schema) {
                continue;
            }
            // Go `util.IsNullRejected` normalizes every NOT down first.
            let normalized = push_down_not(predicate, builder);
            if is_null_rejected(builder.fold_context(), &inner_ids, &normalized) {
                join.join_type = LogicalJoinType::Inner;
                return;
            }
        }
    }

    /// Go `LogicalJoin.PredicatePushDown(predicates)`'s LOCAL half
    /// (`logical_join.go:171`): the whole per-join-type attribution, without
    /// the recursion into the children.
    ///
    /// `simplify` is `ruleutil.ApplyPredicateSimplification` /
    /// `ApplyPredicateSimplificationForJoin`, injected because it is a
    /// function POINTER in Go too — `rule/util/misc.go:214`, filled in by
    /// `rule/rule_init.go`'s `init()` to break a package cycle.
    ///
    /// # What is ported
    ///
    /// The per-`JoinType` attribution, which is the rule: which conditions
    /// become `EqualConditions`/`OtherConditions`, which travel to the left
    /// child, which to the right, and which stay above the join (`ret`). For
    /// the inner/semi case that is Go's full body: every bucket plus the
    /// incoming predicates are gathered into one `tempCond`, DNF filters are
    /// extracted, the whole set is simplified, and the result is re-split with
    /// `deriveLeft` and `deriveRight` both set — so an `IS NOT NULL` derived
    /// from an equality on one side becomes a filter on the other. That
    /// attribution is the part the `tidb-executor` driver's
    /// `predicate_push_down` prototype carried, and it is folded in here.
    ///
    /// # Narrowings, by exact blocking Go symbol
    ///
    /// * `DeriveOtherConditions(p, leftSchema, rightSchema, deriveLeft,
    ///   deriveRight)` (`logical_join.go:1247`), which manufactures the
    ///   `IS NOT NULL` filters an OUTER join may push to its inner side.
    /// * `p.updateEQCond()` (`logical_join.go:920`) and `p.SemiJoinRewrite()`,
    ///   which run after the children have been pushed into.
    ///
    /// Every one of those only ever pushes MORE down or narrows a join type
    /// further, so omitting them leaves conditions higher in the tree than Go
    /// would — never lower.
    #[must_use]
    pub fn predicate_push_down_local(
        &mut self,
        predicates: Vec<Expression>,
        left_schema: &Schema,
        right_schema: &Schema,
        all_join_leaf: &[std::sync::Arc<Schema>],
        opts: &SubstituteOptions<'_>,
        simplify: impl Fn(
            Vec<Expression>,
            bool,
            Option<&dyn Fn(&Expression) -> bool>,
        ) -> Vec<Expression>,
        propagate_outer: impl Fn(
            Vec<Expression>,
            Vec<Expression>,
            &Schema,
            &Schema,
            bool,
            Option<&dyn Fn(&Expression) -> bool>,
        ) -> (Vec<Expression>, Vec<Expression>),
        propagate: impl Fn(Vec<Expression>) -> Vec<Expression>,
    ) -> JoinPredicatePushDown {
        let classifier = self.clone();
        // Go's leading `switch p.JoinType`: for everything but the semi/inner
        // and outer-semi families, `OtherConditions` is simplified in place so
        // an obvious logical constant cannot hide a join key.
        match self.join_type {
            LogicalJoinType::AntiLeftOuterSemi
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiSemi
            | LogicalJoinType::Semi
            | LogicalJoinType::Inner => {}
            LogicalJoinType::LeftOuter | LogicalJoinType::RightOuter | LogicalJoinType::FullOuter => {
                let other = std::mem::take(&mut self.other_conditions);
                self.other_conditions = simplify(other, false, None);
            }
        }

        // Go runs `simplifyOuterJoin` before attributing any condition, so a
        // WHERE predicate that null-rejects the inner side converts the join
        // and is then attributed by the INNER arm below.
        Self::simplify_outer_join(self, &predicates, left_schema, right_schema, opts.builder);
        let mut result = JoinPredicatePushDown::default();
        match self.join_type {
            LogicalJoinType::LeftOuter
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiLeftOuterSemi => {
                let null_sensitive = self.join_type != LogicalJoinType::LeftOuter;
                let valid = |expr: &Expression| {
                    classifier.is_valid_constant_propagation_expression(
                        expr,
                        left_schema,
                        right_schema,
                        all_join_leaf,
                        false,
                        false,
                        false,
                        true,
                        opts,
                    )
                };
                let (join_conditions, predicates) = propagate_outer(
                    self.take_all_conditions(),
                    predicates,
                    left_schema,
                    right_schema,
                    null_sensitive,
                    Some(&valid),
                );
                self.attach_on_conds(&join_conditions, left_schema, right_schema, opts);
                let predicates = simplify(predicates, false, None);
                if !predicates.is_empty() {
                    result.dual_conditions = Some(predicates.clone());
                }
                let predicates = extract_filters_from_dn_fs(predicates);
                // Only the LEFT where-condition may be derived: a filter on the
                // null-supplying side would change which rows are preserved.
                let split = self.extract_on_condition(
                    &predicates,
                    left_schema,
                    right_schema,
                    true,
                    false,
                    opts,
                );
                // Go `DeriveOtherConditions(p, left, right, false, true)`:
                // the ON clause's own non-equality conditions still yield the
                // null-supplying side's relaxed and not-null filters.
                let (_, derived_right) =
                    self.derive_other_conditions(left_schema, right_schema, false, true, opts);
                let mut right_cond = std::mem::take(&mut self.right_conditions);
                right_cond.extend(derived_right);
                result.left_cond = split.left;
                result.right_cond = right_cond;
                result.ret = scalar_funcs_to_exprs(&split.equal);
                result.ret.extend(split.other);
                result.ret.extend(split.right);
            }
            LogicalJoinType::RightOuter => {
                let valid = |expr: &Expression| {
                    classifier.is_valid_constant_propagation_expression(
                        expr,
                        left_schema,
                        right_schema,
                        all_join_leaf,
                        false,
                        false,
                        true,
                        false,
                        opts,
                    )
                };
                let predicates = simplify(predicates, true, Some(&valid));
                let (join_conditions, predicates) = propagate_outer(
                    self.take_all_conditions(),
                    predicates,
                    right_schema,
                    left_schema,
                    false,
                    Some(&valid),
                );
                self.attach_on_conds(&join_conditions, left_schema, right_schema, opts);
                if !predicates.is_empty() {
                    result.dual_conditions = Some(predicates.clone());
                }
                let predicates = extract_filters_from_dn_fs(predicates);
                let split = self.extract_on_condition(
                    &predicates,
                    left_schema,
                    right_schema,
                    false,
                    true,
                    opts,
                );
                // Go `DeriveOtherConditions(p, left, right, true, false)`: the
                // ON clause's own non-equality conditions still yield the
                // null-supplying (left) side's relaxed and not-null filters.
                let (derived_left, _) =
                    self.derive_other_conditions(left_schema, right_schema, true, false, opts);
                let mut left_cond = std::mem::take(&mut self.left_conditions);
                left_cond.extend(derived_left);
                result.right_cond = split.right;
                result.left_cond = left_cond;
                result.ret = scalar_funcs_to_exprs(&split.equal);
                result.ret.extend(split.other);
                result.ret.extend(split.left);
            }
            // Go master: "Both children are preserved sides for full outer
            // join. Keep filters above the join and avoid turning one-side ON
            // conditions into child selections."
            LogicalJoinType::FullOuter => {
                let predicates = propagate(extract_filters_from_dn_fs(predicates));
                if !predicates.is_empty() {
                    result.dual_conditions = Some(predicates.clone());
                }
                result.ret = predicates;
            }
            LogicalJoinType::Semi | LogicalJoinType::Inner => {
                let valid = |expr: &Expression| {
                    classifier.is_valid_constant_propagation_expression(
                        expr,
                        left_schema,
                        right_schema,
                        all_join_leaf,
                        true,
                        true,
                        true,
                        true,
                        opts,
                    )
                };
                let mut temp_cond = Vec::with_capacity(
                    self.left_conditions.len()
                        + self.right_conditions.len()
                        + self.equal_conditions.len()
                        + self.other_conditions.len()
                        + predicates.len(),
                );
                temp_cond.extend(self.left_conditions.iter().cloned());
                temp_cond.extend(self.right_conditions.iter().cloned());
                temp_cond.extend(scalar_funcs_to_exprs(&self.equal_conditions));
                temp_cond.extend(self.other_conditions.iter().cloned());
                temp_cond.extend(predicates);
                let temp_cond = simplify(extract_filters_from_dn_fs(temp_cond), true, Some(&valid));
                if !temp_cond.is_empty() {
                    result.dual_conditions = Some(temp_cond.clone());
                }
                let split = self.extract_on_condition(
                    &temp_cond,
                    left_schema,
                    right_schema,
                    true,
                    true,
                    opts,
                );
                self.left_conditions = Vec::new();
                self.right_conditions = Vec::new();
                self.equal_conditions = split.equal;
                self.other_conditions = split.other;
                result.left_cond = split.left;
                result.right_cond = split.right;
            }
            LogicalJoinType::AntiSemi => {
                let valid = |expr: &Expression| {
                    classifier.is_valid_constant_propagation_expression(
                        expr,
                        left_schema,
                        right_schema,
                        all_join_leaf,
                        false,
                        false,
                        false,
                        true,
                        opts,
                    )
                };
                let (join_conditions, predicates) = propagate_outer(
                    self.take_all_conditions(),
                    predicates,
                    left_schema,
                    right_schema,
                    true,
                    Some(&valid),
                );
                self.attach_on_conds(&join_conditions, left_schema, right_schema, opts);
                let predicates = simplify(predicates, true, Some(&valid));
                if !predicates.is_empty() {
                    result.dual_conditions = Some(predicates.clone());
                }
                let split = self.extract_on_condition(
                    &predicates,
                    left_schema,
                    right_schema,
                    true,
                    true,
                    opts,
                );
                // Go: do NOT derive `is not null` for an anti join; see the
                // three counterexamples at `logical_join.go:273`.
                result.left_cond = split.left;
                let mut right_cond = std::mem::take(&mut self.right_conditions);
                right_cond.extend(split.right);
                result.right_cond = right_cond;
            }
        }
        result.left_cond = remove_dup_exprs(result.left_cond);
        result.right_cond = remove_dup_exprs(result.right_cond);
        result.left_cond =
            tidb_planner_core_constraint::delete_true_exprs_by_schema(left_schema, result.left_cond);
        result.right_cond =
            tidb_planner_core_constraint::delete_true_exprs_by_schema(right_schema, result.right_cond);
        result
    }

    /// Go master `simplifyFullOuterJoin`: a predicate null-rejecting the
    /// left side drops the unmatched-right rows (a left outer join), one
    /// null-rejecting the right drops the unmatched-left rows (a right outer
    /// join), both make it an inner join.
    fn simplify_full_outer_join(
        predicates: &[Expression],
        left_schema: &Schema,
        right_schema: &Schema,
        builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
    ) -> LogicalJoinType {
        let ids = |schema: &Schema| schema.columns.iter().map(|column| column.unique_id).collect::<Vec<i64>>();
        let (left_ids, right_ids) = (ids(left_schema), ids(right_schema));
        let (mut left_null_rejected, mut right_null_rejected) = (false, false);
        for predicate in predicates {
            // Go `util.IsNullRejected` normalizes every NOT down first.
            let normalized = push_down_not(predicate, builder);
            if !left_null_rejected && is_null_rejected(builder.fold_context(), &left_ids, &normalized) {
                left_null_rejected = true;
            }
            if !right_null_rejected && is_null_rejected(builder.fold_context(), &right_ids, &normalized) {
                right_null_rejected = true;
            }
            if left_null_rejected && right_null_rejected {
                return LogicalJoinType::Inner;
            }
        }
        if left_null_rejected {
            return LogicalJoinType::LeftOuter;
        }
        if right_null_rejected {
            return LogicalJoinType::RightOuter;
        }
        LogicalJoinType::FullOuter
    }

    fn take_all_conditions(&mut self) -> Vec<Expression> {
        let mut conditions = Vec::with_capacity(
            self.equal_conditions.len()
                + self.left_conditions.len()
                + self.right_conditions.len()
                + self.other_conditions.len(),
        );
        conditions.extend(scalar_funcs_to_exprs(&std::mem::take(
            &mut self.equal_conditions,
        )));
        conditions.append(&mut self.left_conditions);
        conditions.append(&mut self.right_conditions);
        conditions.append(&mut self.other_conditions);
        conditions
    }

    #[allow(clippy::too_many_arguments)]
    fn is_valid_constant_propagation_expression(
        &self,
        condition: &Expression,
        left_schema: &Schema,
        right_schema: &Schema,
        all_join_leaf: &[std::sync::Arc<Schema>],
        derive_left: bool,
        derive_right: bool,
        can_left_push_down: bool,
        can_right_push_down: bool,
        opts: &SubstituteOptions<'_>,
    ) -> bool {
        let mut classifier = self.clone();
        let split = classifier.extract_on_condition(
            std::slice::from_ref(condition),
            left_schema,
            right_schema,
            derive_left,
            derive_right,
            opts,
        );
        if !split.other.is_empty() {
            return false;
        }
        let same_leaf = || {
            let columns = column_refs(condition);
            columns.len() == 1
                || all_join_leaf
                    .iter()
                    .any(|schema| columns.iter().all(|column| schema.contains(column)))
        };
        if !split.left.is_empty() {
            return can_left_push_down && same_leaf();
        }
        if !split.right.is_empty() {
            return can_right_push_down && same_leaf();
        }
        true
    }

    /// Go `LogicalJoin.ExtractUsedCols(parentUsedCols)`
    /// (`logical_join.go:1212`): every column the join itself reads, added to
    /// the parent's, then split by which child can resolve it.
    #[must_use]
    pub fn extract_used_cols(
        &self,
        parent_used_cols: &[Column],
    ) -> (Vec<Column>, Vec<Column>) {
        let mut used = parent_used_cols.to_vec();
        for function in self.equal_conditions.iter().chain(&self.na_eq_conditions) {
            used.extend(extract_columns(&Expression::ScalarFunction(
                function.clone().into(),
            )));
        }
        for bucket in [
            &self.left_conditions,
            &self.right_conditions,
            &self.other_conditions,
        ] {
            for cond in bucket {
                used.extend(extract_columns(cond));
            }
        }
        let mut left_cols = Vec::new();
        let mut right_cols = Vec::new();
        let [left, right] = self.base.children() else {
            return (left_cols, right_cols);
        };
        for column in used {
            if plan_can_resolve_used_col(left, &column) {
                left_cols.push(column);
            } else if plan_can_resolve_used_col(right, &column) {
                right_cols.push(column);
            }
        }
        (left_cols, right_cols)
    }

    /// Go `LogicalJoin.BuildKeyInfo(selfSchema, childSchema)`
    /// (`logical_join.go:365`).
    ///
    /// A semi join outputs left rows, so it keeps the left child's keys. An
    /// inner or one-sided outer join keeps a child's keys when the OTHER
    /// child's join keys cover one of its own keys — the join then matches at
    /// most one row from that other side. The null-filling side is excluded,
    /// because a manufactured NULL row destroys uniqueness.
    pub fn build_key_info(&self, self_schema: &mut Schema, child_schema: &[std::sync::Arc<Schema>]) {
        schema_producer::propagate_child_keys(self_schema, child_schema);
        match self.join_type {
            LogicalJoinType::Semi
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiSemi
            | LogicalJoinType::AntiLeftOuterSemi => {
                if let Some(left) = child_schema.first() {
                    self_schema.pk_or_uk = left.pk_or_uk.clone();
                }
            }
            // Go master: a full outer join keeps only the base propagation.
            LogicalJoinType::FullOuter => {}
            LogicalJoinType::Inner | LogicalJoinType::LeftOuter | LogicalJoinType::RightOuter => {
                if self.equal_conditions.is_empty() {
                    return;
                }
                let (left, right) = (child_schema.first(), child_schema.get(1));
                let (Some(left), Some(right)) = (left, right) else {
                    return;
                };
                // A key column counts only when the join's comparison
                // collation can use its own collation to establish uniqueness.
                let mut left_cols = Vec::new();
                let mut right_cols = Vec::new();
                for eq in &self.equal_conditions {
                    let Some((l, r)) = tidb_expr::expr_util::extract::is_col_op_col(eq) else {
                        continue;
                    };
                    if tidb_expr::expr_util::extract::join_key_collation_compatible(eq, l) {
                        left_cols.push(l.clone());
                    }
                    if tidb_expr::expr_util::extract::join_key_collation_compatible(eq, r) {
                        right_cols.push(r.clone());
                    }
                }
                let left_ok = covers_a_key(&left_cols, &left.pk_or_uk);
                let right_ok = covers_a_key(&right_cols, &right.pk_or_uk);
                if left_ok && self.join_type != LogicalJoinType::LeftOuter {
                    self_schema.pk_or_uk.extend(right.pk_or_uk.iter().cloned());
                }
                if right_ok && self.join_type != LogicalJoinType::RightOuter {
                    self_schema.pk_or_uk.extend(left.pk_or_uk.iter().cloned());
                }
            }
        }
    }

    /// Go `LogicalJoin.PreparePossibleProperties(_, childrenProperties)`
    /// (`logical_join.go:646`): both children's orders survive, except that
    /// the null-filled side of an outer join loses its own.
    pub fn prepare_possible_properties(
        &mut self,
        left: &PossiblePropertiesInfo,
        right: &PossiblePropertiesInfo,
    ) -> PossiblePropertiesInfo {
        let has_tiflash = left.has_tiflash && right.has_tiflash;
        self.base.set_has_tiflash(has_tiflash);
        self.left_properties = left.orders.clone();
        self.right_properties = right.orders.clone();
        let mut orders = Vec::new();
        if !matches!(self.join_type, LogicalJoinType::RightOuter | LogicalJoinType::FullOuter) {
            orders.extend(left.orders.iter().cloned());
        }
        if !matches!(
            self.join_type,
            LogicalJoinType::LeftOuter | LogicalJoinType::LeftOuterSemi | LogicalJoinType::FullOuter
        ) {
            orders.extend(right.orders.iter().cloned());
        }
        PossiblePropertiesInfo {
            orders,
            has_tiflash,
        }
    }

    /// Go `LogicalJoin.DeriveStats(childStats, selfSchema, childSchema,
    /// reloads)` (`logical_join.go:560`).
    ///
    /// * a semi/anti-semi join keeps the left profile scaled by the selection
    ///   factor;
    /// * a left-outer-semi join keeps the left profile plus a two-valued
    ///   marker column;
    /// * everything else takes the equal-condition estimate, floored at the
    ///   preserved side's row count for an outer join, and caps every column
    ///   NDV at it.
    ///
    /// # Blocked
    ///
    /// `EqualCondOutCnt` is Go's `cardinality.EstimateFullJoinRowCount(...)`,
    /// which needs the session and both histogram collections. The caller
    /// supplies it here as `equal_cond_out_cnt`; nothing is guessed.
    pub fn derive_stats(
        &mut self,
        child_stats: &[StatsInfo],
        self_schema: &Schema,
        equal_cond_out_cnt: f64,
        reloads: &[bool],
    ) -> Option<(StatsInfo, bool)> {
        let reload = reloads.iter().any(|one| *one);
        if !reload && self.base.base.stats_info().is_some() {
            // Reload GroupNDVs since colGroups may have changed.
            let group_ndvs = self.get_group_ndvs(child_stats).to_vec();
            return crate::reload_group_ndvs(&mut self.base.base, group_ndvs).map(|stats| (stats, false));
        }
        let left = &child_stats[0];
        let right = &child_stats[1];
        self.equal_cond_out_cnt = equal_cond_out_cnt;
        // Go's two anti-semi provenances estimate differently:
        // * a DIRECTLY-built one (NOT IN/EXISTS, TPC-DS q16) takes the
        //   preserved side times SelectionFactor (`logical_join.go:580`;
        //   in-vivo 1537.74 = 1922.18 * 0.8).
        // * one CONVERTED from a LEFT-OUTER join by `wr_order_number IS
        //   NULL` (OuterJoinToSemiJoin, TPC-DS q78) inherits the outer
        //   join's cached stats and displays the preserved side verbatim
        //   (MergeJoin 71637785.35 = the left's row count). The conversion
        //   rule stamps `preserved_side_unscaled` for this branch.
        let mut stats = match self.join_type {
            LogicalJoinType::AntiSemi if self.preserved_side_unscaled => {
                // The cached estimate is the LEFT-OUTER one: the full-join
                // count floored at the preserved side, NDVs capped at it.
                let count = equal_cond_out_cnt.max(left.row_count());
                StatsInfo::new(
                    count,
                    left.col_ndvs()
                        .iter()
                        .chain(right.col_ndvs())
                        .map(|(id, ndv)| (*id, ndv.min(count))),
                )
            }
            LogicalJoinType::Semi | LogicalJoinType::AntiSemi => StatsInfo::new(
                left.row_count() * SELECTION_FACTOR,
                left.col_ndvs()
                    .iter()
                    .map(|(id, ndv)| (*id, ndv * SELECTION_FACTOR)),
            ),
            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
                let mut ndvs: Vec<(i64, f64)> = left
                    .col_ndvs()
                    .iter()
                    .map(|(id, ndv)| (*id, *ndv))
                    .collect();
                if let Some(marker) = self_schema.columns.last() {
                    ndvs.retain(|(id, _)| *id != marker.unique_id);
                    ndvs.push((marker.unique_id, 2.0));
                }
                StatsInfo::new(left.row_count(), ndvs)
            }
            LogicalJoinType::Inner
            | LogicalJoinType::LeftOuter
            | LogicalJoinType::RightOuter
            | LogicalJoinType::FullOuter => {
                let mut count = equal_cond_out_cnt;
                match self.join_type {
                    LogicalJoinType::LeftOuter => count = count.max(left.row_count()),
                    LogicalJoinType::RightOuter => count = count.max(right.row_count()),
                    LogicalJoinType::FullOuter => count = count.max(left.row_count()).max(right.row_count()),
                    _ => {}
                }
                let ndvs = left
                    .col_ndvs()
                    .iter()
                    .chain(right.col_ndvs())
                    .map(|(id, ndv)| (*id, ndv.min(count)));
                StatsInfo::new(count, ndvs)
            }
        };
        stats.set_group_ndvs(self.get_group_ndvs(child_stats).to_vec());
        self.base.base.set_stats(Some(stats.clone()));
        Some((stats, true))
    }

    /// Go `LogicalJoin.getGroupNDVs`: only the outer side's groups are kept.
    fn get_group_ndvs<'s>(&self, child_stats: &'s [StatsInfo]) -> &'s [tidb_planner_property::stats_info::GroupNdv] {
        match self.join_type {
            LogicalJoinType::LeftOuter | LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
                child_stats[0].group_ndvs()
            }
            LogicalJoinType::RightOuter => child_stats[1].group_ndvs(),
            _ => &[],
        }
    }

    /// Go `LogicalJoin.ResolveRedundantColumn(col)`
    /// (`logical_join.go:818`): map a `USING`/`NATURAL JOIN` redundant column
    /// to the canonical visible output column and its name.
    ///
    /// Only an inner join has the mapping: the hidden side of an outer join
    /// can be NULL where the visible column is not.
    #[must_use]
    pub fn resolve_redundant_column<'a>(
        &self,
        col: &Column,
        self_schema: &'a Schema,
        output_names: &'a [FieldName],
    ) -> Option<(&'a Column, Option<&'a FieldName>)> {
        if self.join_type != LogicalJoinType::Inner {
            return None;
        }
        let index = *self.redundant_cols_to_output_idx.get(&col.unique_id)?;
        let column = self_schema.columns.get(index)?;
        Some((column, output_names.get(index)))
    }

    /// Go `LogicalJoin.SemiJoinRewrite`: a semi join from EXISTS, IN or
    /// INTERSECT becomes an inner join with the distinct inner keys, when
    /// `SEMI_JOIN_REWRITE()` or `tidb_opt_enable_semi_join_rewrite` asks for it.
    #[must_use]
    pub fn semi_join_rewrite(self, context: &super::plan_context::RuleContext<'_>) -> LogicalPlan {
        let mut join = self;
        let prefer_rewrite = join.prefer_join_type & REWRITE_SEMI_JOIN != 0;
        if !matches!(join.join_type, LogicalJoinType::Semi | LogicalJoinType::LeftOuterSemi)
            || !(prefer_rewrite || context.enable_semi_join_rewrite)
        {
            return LogicalPlan::Join(Box::new(join));
        }
        let warn = |warning: &str| {
            if let Some(sink) = context.hint_warning_sink {
                sink.set_hint_warning(warning);
            }
        };

        // The hint bit is consumed here even when a later applicability
        // check refuses the rewrite.
        join.prefer_join_type &= !REWRITE_SEMI_JOIN;
        if join.join_type == LogicalJoinType::LeftOuterSemi {
            warn("SEMI_JOIN_REWRITE() is inapplicable for LeftOuterSemiJoin.");
            return LogicalPlan::Join(Box::new(join));
        }
        if !join.left_conditions.is_empty() || !join.other_conditions.is_empty() {
            warn("SEMI_JOIN_REWRITE() is inapplicable for SemiJoin with left conditions or other conditions.");
            return LogicalPlan::Join(Box::new(join));
        }

        let mut children = join.base.take_children();
        let mut right = children.pop().expect("a semi join has two children");
        let mut left = children.pop().expect("a semi join has two children");
        let left_schema = left.schema().expect("the outer side of a semi join has a schema").clone();
        // DECIMAL column provenance is read before the right-side filter is
        // added.
        let can_group_inner = join.equal_conditions.iter().all(|eq| can_deduplicate_join_key(eq, &right));
        if !join.right_conditions.is_empty() {
            let base = BaseLogicalPlan::new(context.allocator, crate::LogicalSelection::TYPE, right.query_block_offset());
            let mut selection = crate::LogicalSelection::new(base, join.right_conditions.clone());
            selection.base.set_children(vec![right]);
            right = LogicalPlan::Selection(Box::new(selection));
        }
        let outer_handle = if can_group_inner {
            None
        } else {
            // Joining before deduplication can repeat evaluation of the
            // right-side filter.
            let handle = can_join_before_dedup(&right)
                .then(|| expose_outer_handle(&mut left, context.opt_prefix_index_single_scan))
                .flatten();
            if handle.is_none() {
                // Predicate pushdown can retry with the session variable
                // enabled.
                if prefer_rewrite {
                    warn("SEMI_JOIN_REWRITE() is inapplicable because neither inner keys nor an outer handle can safely deduplicate matches.");
                }
                if !join.right_conditions.is_empty() {
                    right = right.base_mut().take_children().remove(0);
                }
                join.base.set_children(vec![left, right]);
                return LogicalPlan::Join(Box::new(join));
            }
            handle
        };
        if can_group_inner {
            let inner_keys = join.extract_join_keys(1);
            let keys = inner_keys.columns.clone();
            let mut sub_agg = build_distinct_for_schema(context.allocator, right, inner_keys, None, keys);
            let mut schema = sub_agg.base.base.schema().expect("the aggregation was just given one").clone();
            sub_agg.build_self_key_info(&mut schema);
            sub_agg.base.base.set_schema(Some(schema));
            right = LogicalPlan::Aggregation(Box::new(sub_agg));
        }

        let query_block_offset = join.base.base.query_block_offset();
        let mut inner_join = LogicalJoin::new(
            BaseLogicalPlan::new(context.allocator, LogicalJoin::TYPE, query_block_offset),
            LogicalJoinType::Inner,
        );
        inner_join.hint_info = join.hint_info;
        inner_join.internal_hint_info = join.internal_hint_info;
        inner_join.prefer_join_type = join.prefer_join_type;
        inner_join.prefer_join_order = join.prefer_join_order;
        inner_join.internal_prefer_join_order = join.internal_prefer_join_order;
        inner_join.base.base.set_schema(tidb_expr::schema::merge_schema(left.schema(), right.schema()));
        inner_join.attach_on_conds(
            &join.equal_conditions.into_iter().map(Expression::from).collect::<Vec<_>>(),
            left.schema_or_empty(),
            right.schema_or_empty(),
            &SubstituteOptions::new(context.builder),
        );
        inner_join.base.set_children(vec![left, right]);
        let inner_join = LogicalPlan::Join(Box::new(inner_join));
        if let Some(outer_handle) = outer_handle {
            let output = join.base.base.schema().cloned().unwrap_or(left_schema);
            let names = join.base.base.output_names_shared().cloned();
            return LogicalPlan::Aggregation(Box::new(build_distinct_for_schema(context.allocator, inner_join, output, names, outer_handle)));
        }
        let mut projection = crate::LogicalProjection::new(
            BaseLogicalPlan::new(context.allocator, crate::LogicalProjection::TYPE, query_block_offset),
            left_schema.columns.iter().cloned().map(Expression::Column).collect(),
        );
        projection.base.set_children(vec![inner_join]);
        projection.base.base.set_schema(Some(left_schema));
        LogicalPlan::Projection(Box::new(projection))
    }

    /// Go `LogicalJoin.RegisterRedundantColumnMapping(redundantCol,
    /// visibleCol)` (`logical_join.go:796`), recorded against the visible
    /// column's position in the output schema.
    ///
    /// The registration is refused when the two columns' result types differ,
    /// which is Go's `redundantColumnRemapTypesMatch` guard: remapping across
    /// types would change the value the user reads back.
    pub fn register_redundant_column_mapping(
        &mut self,
        redundant_col: &Column,
        visible_col: &Column,
        self_schema: &Schema,
    ) -> bool {
        if !redundant_column_remap_types_match(redundant_col, visible_col) {
            return false;
        }
        let index = self_schema.column_index(visible_col);
        if index < 0 {
            return false;
        }
        self.redundant_cols_to_output_idx
            .insert(redundant_col.unique_id, index as usize);
        true
    }

    /// Go `LogicalJoin.Hash64(h)`
    /// (`logicalop/hash64_equals_generated.go`).
    #[must_use]
    pub fn hash64(&self, schema: Option<&Schema>) -> u64 {
        let mut hasher = new_hash_equaler();
        hasher.hash_uint64(schema_producer::schema_hash64(schema));
        hasher.hash_int(self.join_type as i64);
        for bucket in [&self.equal_conditions, &self.na_eq_conditions] {
            hasher.hash_int(bucket.len() as i64);
            for function in bucket {
                hasher.hash_bytes(function.hash_code());
            }
        }
        for bucket in [
            &self.left_conditions,
            &self.right_conditions,
            &self.other_conditions,
        ] {
            hasher.hash_int(bucket.len() as i64);
            for cond in bucket {
                let mut cond = cond.clone();
                hasher.hash_bytes(cond.hash_code());
            }
        }
        hasher.sum64()
    }

    /// Go `LogicalJoin.Equals(other)`.
    #[must_use]
    pub fn equals(
        &self,
        self_schema: Option<&Schema>,
        other: &Self,
        other_schema: Option<&Schema>,
    ) -> bool {
        schema_producer::schema_equals(self_schema, other_schema)
            && self.join_type == other.join_type
            && scalar_lists_equal(&self.equal_conditions, &other.equal_conditions)
            && scalar_lists_equal(&self.na_eq_conditions, &other.na_eq_conditions)
            && expr_lists_equal(&self.left_conditions, &other.left_conditions)
            && expr_lists_equal(&self.right_conditions, &other.right_conditions)
            && expr_lists_equal(&self.other_conditions, &other.other_conditions)
    }
}

pub use tidb_expr::expression::is_eq_cond_from_in;

/// Go `redundantColumnRemapTypesMatch(redundantCol, visibleCol)`
/// (`logical_join.go:810`).
#[must_use]
pub fn redundant_column_remap_types_match(redundant_col: &Column, visible_col: &Column) -> bool {
    match (&redundant_col.ret_type, &visible_col.ret_type) {
        (Some(left), Some(right)) => {
            left.code() == right.code()
                && left.flen() == right.flen()
                && left.decimal() == right.decimal()
        }
        (None, None) => true,
        _ => false,
    }
}

/// The `deriveLeft`/`deriveRight` half of `ExtractOnCondition`: a not-null
/// filter on a nullable join-key column whose predicate rejects nulls.
fn derive_not_null(
    column: &Column,
    schema: &Schema,
    predicate: &Expression,
    opts: &SubstituteOptions<'_>,
) -> Option<Expression> {
    let inner_ids: Vec<i64> = schema.columns.iter().map(|c| c.unique_id).collect();
    if !is_null_rejected(opts.builder.fold_context(), &inner_ids, predicate) {
        return None;
    }
    let already_not_null = column
        .ret_type
        .as_deref()
        .is_some_and(|ty| ty.flags() & FieldTypeFlags::NOT_NULL != 0);
    if already_not_null {
        return None;
    }
    build_not_null_expr(Expression::Column(column.clone()), opts).ok()
}

/// Go `deriveNotNullExpr` (`logical_join.go:2206`): `not(isnull(col))` from a
/// col-op-col condition whose null-rejection `schema` implies, where `col` is
/// whichever operand the schema names. `DeriveOtherConditions`' per-side arm.
fn derive_not_null_for_schema(
    expr: &Expression,
    schema: &Schema,
    opts: &SubstituteOptions<'_>,
) -> Option<Expression> {
    let Expression::ScalarFunction(binop) = expr else {
        return None;
    };
    let args = binop.get_args();
    if args.len() != 2 {
        return None;
    }
    let (Expression::Column(arg0), Expression::Column(arg1)) = (&args[0], &args[1]) else {
        return None;
    };
    let child_col = schema
        .retrieve_column(arg0)
        .or_else(|| schema.retrieve_column(arg1))?;
    derive_not_null(child_col, schema, expr, opts)
}

/// The `checkColumnsMatchPKOrUK` closure of `LogicalJoin.BuildKeyInfo`: some
/// key of `keys` is wholly contained in `cols`.
fn covers_a_key(cols: &[Column], keys: &[Vec<Column>]) -> bool {
    if keys.is_empty() {
        return false;
    }
    keys.iter().any(|key| {
        key.iter().all(|key_column| {
            cols.iter()
                .any(|column| column.unique_id == key_column.unique_id)
        })
    })
}

fn prepend<T>(existing: &mut Vec<T>, mut incoming: Vec<T>) {
    incoming.append(existing);
    *existing = incoming;
}

fn scalar_lists_equal(left: &[tidb_expr::expression::SharedScalarFunction], right: &[tidb_expr::expression::SharedScalarFunction]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(a, b)| {
            schema_producer::expressions_equal(
                &Expression::ScalarFunction(a.clone()),
                &Expression::ScalarFunction(b.clone()),
            )
        })
}

fn expr_lists_equal(left: &[Expression], right: &[Expression]) -> bool {
    schema_producer::expression_lists_equal(left, right)
}

impl LogicalJoin {
    /// Go `LogicalJoin.ExtractFD` (`logical_join.go`).
    pub(crate) fn extract_fd(&self, ctx: &mut FdExtractionContext<'_>) -> FdSet {
        match self.join_type {
            LogicalJoinType::Inner => self.extract_fd_for_inner_join(Vec::new(), ctx),
            LogicalJoinType::LeftOuter | LogicalJoinType::RightOuter => self.extract_fd_for_outer_join(Vec::new(), ctx),
            LogicalJoinType::Semi => self.extract_fd_for_semi_join(Vec::new(), ctx),
            _ => FdSet::new(),
        }
    }

    /// Go `append(ScalarFuncs2Exprs(p.EqualConditions), p.OtherConditions...)`:
    /// "some join eq conditions are stored in the OtherConditions."
    fn equal_and_other_conditions(&self) -> Vec<Expression> {
        let mut conditions = scalar_funcs_2_exprs(self.equal_conditions.clone());
        conditions.extend_from_slice(&self.other_conditions);
        conditions
    }

    /// Go `LogicalJoin.ExtractFDForSemiJoin`: "since semi join will keep the
    /// part or all rows of the outer table, it's outer FD can be saved."
    pub(crate) fn extract_fd_for_semi_join(
        &self,
        equiv_from_apply: Vec<[FastIntSet; 2]>,
        ctx: &mut FdExtractionContext<'_>,
    ) -> FdSet {
        let children = self.base.children();
        let mut fds = children[0].extract_fd_with_context(ctx);
        children[1].extract_fd_with_context(ctx);
        let not_null = extract_not_null_from_conds(&self.equal_and_other_conditions(), ctx.eval);
        let constants = extract_constant_cols(&self.left_conditions, ctx.column_ids, &mut fds);
        for [left, right] in equiv_from_apply {
            fds.add_equivalence(left, right);
        }
        fds.make_not_null(not_null);
        fds.add_constants(constants);
        fds
    }

    /// Go `LogicalJoin.ExtractFDForInnerJoin`.
    pub(crate) fn extract_fd_for_inner_join(
        &self,
        equiv_from_apply: Vec<[FastIntSet; 2]>,
        ctx: &mut FdExtractionContext<'_>,
    ) -> FdSet {
        let children = self.base.children();
        let right_fd = children[1].extract_fd_with_context(ctx);
        let mut fds = children[0].extract_fd_with_context(ctx);
        fds.make_cartesian_product(&right_fd);
        add_condition_facts(ctx, &mut fds, &self.equal_and_other_conditions());
        for [left, right] in equiv_from_apply {
            fds.add_equivalence(left, right);
        }
        // "merge the not-null-cols/registered-map from both side together."
        fds.not_null_cols.union_with(&right_fd.not_null_cols);
        for (hash, id) in right_fd.hash_code_to_unique_id {
            fds.hash_code_to_unique_id.entry(hash).or_insert(id);
        }
        fds.group_by_cols.union_with(&right_fd.group_by_cols);
        fds.has_agg_built |= right_fd.has_agg_built;
        fds
    }

    /// Go `LogicalJoin.ExtractFDForOuterJoin`.
    pub(crate) fn extract_fd_for_outer_join(
        &self,
        equiv_from_apply: Vec<[FastIntSet; 2]>,
        ctx: &mut FdExtractionContext<'_>,
    ) -> FdSet {
        let children = self.base.children();
        let mut outer_fd = children[0].extract_fd_with_context(ctx);
        let mut inner_fd = children[1].extract_fd_with_context(ctx);
        let mut inner_conditions = &self.right_conditions;
        let mut outer_conditions = &self.left_conditions;
        let mut outer_cols = schema_columns(children[0].schema());
        let mut inner_cols = schema_columns(children[1].schema());
        if self.join_type == LogicalJoinType::RightOuter {
            std::mem::swap(&mut outer_fd, &mut inner_fd);
            std::mem::swap(&mut inner_conditions, &mut outer_conditions);
            std::mem::swap(&mut outer_cols, &mut inner_cols);
        }

        let mut conditions = self.equal_and_other_conditions();
        conditions.extend_from_slice(inner_conditions);
        conditions.extend_from_slice(outer_conditions);
        let not_null = extract_not_null_from_conds(&conditions, ctx.eval);
        let mut filter_fd = FdSet::new();
        let constants = extract_constant_cols(&conditions, ctx.column_ids, &mut filter_fd);
        let mut equivalences = extract_equivalence_cols(&conditions, ctx.column_ids, &mut filter_fd);
        filter_fd.add_constants(constants);
        // "since project correlated col{t1.a} is equivalent to t1.a, we should
        // maintain t1.a == col#9 [...] before the fds.MakeOuterJoin()."
        equivalences.extend(equiv_from_apply);
        let mut outer_equivalent = FastIntSet::default();
        let mut across = 0_usize;
        for [left, right] in equivalences {
            if left.subset_of(&outer_cols) && right.subset_of(&inner_cols) {
                outer_equivalent.union_with(&left);
                across += 1;
            } else if left.subset_of(&inner_cols) && right.subset_of(&outer_cols) {
                outer_equivalent.union_with(&right);
                across += 1;
            }
            filter_fd.add_equivalence(left, right);
        }
        filter_fd.make_not_null(not_null);

        // "pre-perceive the filters for the convenience judgement of 3.3.1."
        let mut options = OuterJoinOptions::default();
        options.skip_rule_331 = across == 0 || {
            let filtered = outer_conditions.iter().chain(self.other_conditions.iter()).flat_map(column_refs);
            FastIntSet::new(filtered.map(|column| column.unique_id))
                .intersects(&outer_cols.difference(&outer_equivalent))
        };
        options.only_inner_filter =
            self.equal_conditions.is_empty() && outer_conditions.is_empty() && self.other_conditions.is_empty();
        // "if one of the inner condition is constant false, the inner side are
        // all null, left make constant all of that."
        options.inner_is_false = options.only_inner_filter
            && inner_conditions.iter().any(|condition| {
                matches!(condition, Expression::Constant(constant)
                    if constant.deferred_expr.is_none()
                        && constant.param_marker.is_none()
                        && constant.value.to_bool().is_ok_and(|value| value.value == 0))
            });
        outer_fd.make_outer_join(&inner_fd, &filter_fd, &outer_cols, &inner_cols, options);
        outer_fd
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            join_type: self.join_type,
            reordered: self.reordered,
            straight_join: self.straight_join,
            prefer_join_type: self.prefer_join_type,
            prefer_join_order: self.prefer_join_order,
            internal_prefer_join_order: self.internal_prefer_join_order,
            hint_info: self.hint_info.clone(),
            internal_hint_info: self.internal_hint_info.clone(),
            left_prefer_join_type: self.left_prefer_join_type,
            right_prefer_join_type: self.right_prefer_join_type,
            equal_conditions: self.equal_conditions.clone(),
            na_eq_conditions: self.na_eq_conditions.clone(),
            left_conditions: self.left_conditions.clone(),
            right_conditions: self.right_conditions.clone(),
            other_conditions: self.other_conditions.clone(),
            left_properties: self.left_properties.clone(),
            right_properties: self.right_properties.clone(),
            default_values: self.default_values.clone(),
            full_schema: self.full_schema.clone(),
            full_names: self.full_names.clone(),
            redundant_cols_to_output_idx: self.redundant_cols_to_output_idx.clone(),
            prefer_correlate: self.prefer_correlate,
            can_treat_unknown_as_false: self.can_treat_unknown_as_false,
            equal_cond_out_cnt: self.equal_cond_out_cnt,
            preserved_side_unscaled: self.preserved_side_unscaled,
            from_decorrelated_apply: self.from_decorrelated_apply,
        }
    }
}

/// Go `expression.PropagateConstant(ctx, valid, conditions...)` under the
/// rule context, with its statement side effect.
#[must_use]
pub fn propagate_constant(
    ctx: &super::plan_context::RuleContext<'_>,
    conditions: Vec<Expression>,
    valid: Option<&dyn Fn(&Expression) -> bool>,
) -> Vec<Expression> {
    let outcome = tidb_expr::constant_propagation::propagate_constant(ctx.builder, ctx.use_plan_cache, conditions, valid);
    outcome_conditions(ctx, outcome)
}

/// Go `expression.PropagateConstantForJoin`, with its statement side effect.
#[must_use]
pub fn propagate_constant_for_join(
    ctx: &super::plan_context::RuleContext<'_>,
    left_schema: &Schema,
    right_schema: &Schema,
    conditions: Vec<Expression>,
    valid: Option<&dyn Fn(&Expression) -> bool>,
) -> Vec<Expression> {
    let outcome = tidb_expr::constant_propagation::propagate_constant_for_join(
        ctx.builder,
        ctx.use_plan_cache,
        ctx.always_keep_join_key,
        left_schema,
        right_schema,
        conditions,
        valid,
    );
    outcome_conditions(ctx, outcome)
}

/// The propagated conditions, once the statement knows whether they hold for
/// its current parameters only.
fn outcome_conditions(
    ctx: &super::plan_context::RuleContext<'_>,
    outcome: tidb_expr::constant_propagation::PropagationOutcome,
) -> Vec<Expression> {
    if let (Some(marker), Some(reason)) = (ctx.plan_cache_marker, outcome.skip_plan_cache_reason) {
        marker.set_skip_plan_cache(reason);
    }
    outcome.conditions
}

/// Go `LogicalJoin.outerJoinPropConst`'s `expression.PropConstForOuterJoin`
/// call, with its statement side effect.
#[must_use]
pub fn propagate_constant_for_outer_join(
    ctx: &super::plan_context::RuleContext<'_>,
    join_conditions: Vec<Expression>,
    filter_conditions: Vec<Expression>,
    outer_schema: &Schema,
    inner_schema: &Schema,
    null_sensitive: bool,
    valid: Option<&dyn Fn(&Expression) -> bool>,
) -> (Vec<Expression>, Vec<Expression>) {
    let outcome = tidb_expr::constant_propagation::prop_const_for_outer_join(
        ctx.builder,
        ctx.use_plan_cache,
        join_conditions,
        filter_conditions,
        outer_schema,
        inner_schema,
        ctx.always_keep_join_key,
        null_sensitive,
        valid,
    );
    if let (Some(marker), Some(reason)) = (ctx.plan_cache_marker, outcome.skip_plan_cache_reason) {
        marker.set_skip_plan_cache(reason);
    }
    (outcome.join_conditions, outcome.filter_conditions)
}

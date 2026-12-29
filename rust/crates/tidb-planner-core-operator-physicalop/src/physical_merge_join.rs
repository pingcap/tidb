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

//! Go `pkg/planner/core/operator/physicalop/physical_merge_join.go`.

use tidb_datatype::{Datum, EvalType, FieldTypeCode};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_hint::join_hint_flags;
use tidb_intset::FastIntSet;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_logicalop::{LogicalJoin, LogicalPlan};
use tidb_planner_property::{PhysicalProperty, SortItem, TaskType};
use tidb_planner_util::misc::get_max_sort_prefix;

use crate::exhaust_context::ExhaustContext;
use crate::{base_physical_join_memory_usage, BasePhysicalPlan, PhysicalPlan, PlanBox};

/// Go `physicalop.PhysicalMergeJoin`.
#[derive(Clone, Debug)]
pub struct PhysicalMergeJoin {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `BasePhysicalJoin.JoinType`.
    pub join_type: LogicalJoinType,
    /// Go `BasePhysicalJoin.LeftJoinKeys`, in merge order.
    pub left_join_keys: Vec<Column>,
    /// Go `BasePhysicalJoin.RightJoinKeys`, in merge order.
    pub right_join_keys: Vec<Column>,
    /// Go `BasePhysicalJoin.IsNullEQ`, aligned with the merge keys.
    pub is_null_eq: Vec<bool>,
    /// Go `BasePhysicalJoin.LeftConditions`.
    pub left_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.RightConditions`.
    pub right_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.OtherConditions`.
    pub other_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.DefaultValues`, used to pad the inner side of an
    /// outer join when the planner supplied non-NULL defaults.
    pub default_values: Vec<Datum>,
    /// Go `PhysicalMergeJoin.Desc`.
    pub desc: bool,
    /// Go `PhysicalMergeJoin.CompareFuncs` (`initCompareFuncs`).
    pub compare_funcs: Vec<tidb_expr::builtin_compare::CompareFunc>,
}

impl Default for PhysicalMergeJoin {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            join_type: LogicalJoinType::Inner,
            left_join_keys: Vec::new(),
            right_join_keys: Vec::new(),
            is_null_eq: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            default_values: Vec::new(),
            desc: false,
            compare_funcs: Vec::new(),
        }
    }
}

impl PhysicalMergeJoin {
    /// Go `initCompareFuncs`: one `GetCmpFunction` per key pair.
    pub fn init_compare_funcs(&mut self) {
        self.compare_funcs = self
            .left_join_keys
            .iter()
            .zip(&self.right_join_keys)
            .map(|(left, right)| {
                tidb_expr::builtin_compare::get_cmp_function(
                    &Expression::Column(left.clone()),
                    &Expression::Column(right.clone()),
                )
            })
            .collect();
    }

    /// Go `PhysicalMergeJoin.MemoryUsage` (`physical_merge_join.go:340-347`):
    /// the join base plus one `CompareFunc` per key pair.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::{SIZE_OF_BOOL, SIZE_OF_FUNC, SIZE_OF_SLICE};
        base_physical_join_memory_usage(
            &self.base,
            &[
                self.left_join_keys.as_slice(),
                self.right_join_keys.as_slice(),
            ],
            &self.is_null_eq,
            &[
                self.left_conditions.as_slice(),
                self.right_conditions.as_slice(),
                self.other_conditions.as_slice(),
            ],
            &self.default_values,
        ) + SIZE_OF_SLICE
            + self.left_join_keys.len() as i64 * SIZE_OF_FUNC
            + SIZE_OF_BOOL
    }

    /// Go `tryToGetChildReqProp`: what the merge join asks of its children,
    /// or `None` when it can not satisfy `prop` at all. `get_constant_cols`
    /// is called only when `prop` asks for an order.
    fn try_to_get_child_req_prop(
        &self,
        prop: &PhysicalProperty,
        get_constant_cols: &dyn Fn() -> FastIntSet,
    ) -> Option<[PhysicalProperty; 2]> {
        let (all, desc) = prop.all_same_order();
        if !prop.is_sort_item_empty() {
            // sort merge join fits the cases of massive ordered data, so desc scan is always expensive.
            if !all {
                return None;
            }
            let constant_cols = get_constant_cols();
            let compatible = |keys| is_sort_prop_compatible_with_join_keys(&prop.sort_items, keys, &constant_cols);
            let match_left = compatible(&self.left_join_keys);
            let match_right = compatible(&self.right_join_keys);
            if (!match_left && !match_right)
                || (match_right && self.join_type == LogicalJoinType::LeftOuter)
                || (match_left && self.join_type == LogicalJoinType::RightOuter)
            {
                return None;
            }
        }
        let child_prop = |keys| PhysicalProperty {
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::new(TaskType::Root, keys, desc, f64::MAX, false)
        };
        Some([child_prop(&self.left_join_keys), child_prop(&self.right_join_keys)])
    }
}

/// Go `PhysicalMergeJoin{…}.Init(…)` over a logical join, with its schema and
/// its compare functions.
fn new_physical_merge_join(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    (left_join_keys, right_join_keys): (Vec<Column>, Vec<Column>),
    is_null_eq: Vec<bool>,
    other_conditions: Vec<Expression>,
    ctx: &ExhaustContext<'_>,
) -> PhysicalMergeJoin {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "MergeJoin",
        p.base.base.query_block_offset(),
        ctx.scale_by_expect_cnt(&p.base, prop),
        Vec::new(),
    );
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    let mut merge_join = PhysicalMergeJoin {
        base,
        join_type: p.join_type,
        left_join_keys,
        right_join_keys,
        is_null_eq,
        left_conditions: p.left_conditions.clone(),
        right_conditions: p.right_conditions.clone(),
        other_conditions,
        default_values: p.default_values.clone(),
        desc: prop.all_same_order().1,
        compare_funcs: Vec::new(),
    };
    merge_join.init_compare_funcs();
    merge_join
}

/// Go `GetMergeJoin`: one merge join per order the left child can provide
/// that covers every join key, then the enforced one.
#[must_use]
pub fn get_merge_join(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    get_constant_cols: &dyn Fn() -> FastIntSet,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    let (left_join_keys, right_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();
    // EnumType/SetType Unsupported: merge join conflicts with index order.
    // ref: https://github.com/pingcap/tidb/issues/24473, https://github.com/pingcap/tidb/issues/25669
    let is_enum_or_set = |key: &Column| {
        key.get_static_type().is_some_and(|tp| matches!(tp.code(), FieldTypeCode::Enum | FieldTypeCode::Set))
    };
    // TODO: support null equal join keys for merge join
    if left_join_keys.iter().chain(&right_join_keys).any(is_enum_or_set) || has_null_eq {
        return Vec::new();
    }
    let mut joins = Vec::with_capacity(p.left_properties.len() + 1);
    for lhs_child_property in &p.left_properties {
        let offsets = get_max_sort_prefix(lhs_child_property, &left_join_keys);
        // If not all equal conditions hit properties. We ban merge join heuristically. Because in this case, merge join
        // may get a very low performance. In executor, executes join results before other conditions filter it.
        // And skip the cartesian join case, unless we force to use merge join.
        if offsets.len() < left_join_keys.len() || left_join_keys.is_empty() {
            continue;
        }
        let left_keys = &lhs_child_property[..offsets.len()];
        let right_keys: Vec<Column> = offsets.iter().map(|&offset| right_join_keys[offset].clone()).collect();
        // right side should also be full match.
        if find_max_prefix_len(&p.right_properties, &right_keys) < offsets.len() {
            continue;
        }
        if !check_join_key_collation(left_keys, &right_keys) {
            continue;
        }
        let mut merge_join = new_physical_merge_join(
            p,
            prop,
            (left_keys.to_vec(), right_keys),
            offsets.iter().map(|&offset| is_null_eq[offset]).collect(),
            move_equal_to_other_conditions(p, &offsets),
            ctx,
        );
        let Some(mut req_props) = merge_join.try_to_get_child_req_prop(prop, get_constant_cols) else {
            continue;
        };
        // Adjust expected count for children nodes.
        let row_count = |plan: &LogicalPlan| plan.stats_info().map_or(0.0, |stats| stats.row_count());
        let join_rows = p.base.base.stats_info().map_or(0.0, |stats| stats.row_count());
        if prop.expected_cnt < join_rows {
            // A semi/anti-semi join acts as a filter on its outer side, so its
            // ordered children take the ordering penalty even when the parent
            // (a bare LIMIT) requires no order.
            let apply_ordering_penalty = !prop.is_sort_item_empty()
                || matches!(p.join_type, LogicalJoinType::Semi | LogicalJoinType::AntiSemi);
            for (req_prop, child) in req_props.iter_mut().zip(p.base.children()) {
                req_prop.expected_cnt = calc_child_expected_cnt(
                    ctx,
                    prop.expected_cnt,
                    apply_ordering_penalty,
                    row_count(child),
                    join_rows,
                );
            }
        }
        merge_join.base.set_children_req_props(req_props.into_iter().map(Some).collect());
        joins.push(PhysicalPlan::MergeJoin(PlanBox::new(merge_join)));
    }

    let prefer_merge_join = p.prefer_any(&[join_hint_flags::MERGE_JOIN]);
    if p.prefer_any(&[join_hint_flags::NO_MERGE_JOIN]) {
        if !prefer_merge_join {
            return Vec::new();
        }
        ctx.set_hint_warning("Some MERGE_JOIN and NO_MERGE_JOIN hints conflict, NO_MERGE_JOIN is ignored");
    }
    // If TiDB_SMJ hint is existed, it should consider enforce merge join,
    // because we can't trust lhsChildProperty completely.
    // If hash join is not allowed, generate as many other types of join as
    // possible to avoid 'cant-find-plan' error.
    if prefer_merge_join || should_skip_hash_join(p, ctx) {
        joins.extend(get_enforced_merge_join(p, prop, ctx));
    }
    joins
}

/// Go `getEnforcedMergeJoin`: the join keys reordered so that the required
/// order is their prefix, and both children may sort themselves into it.
fn get_enforced_merge_join(p: &LogicalJoin, prop: &PhysicalProperty, ctx: &ExhaustContext<'_>) -> Option<PhysicalPlan> {
    // Check whether SMJ can satisfy the required property
    let (left_join_keys, right_join_keys, is_null_eq, has_null_eq) = p.get_join_keys();
    let (all, desc) = prop.all_same_order();
    // TODO: support null equal join keys for merge join
    if has_null_eq || !all {
        return None;
    }
    let mut offsets = Vec::with_capacity(left_join_keys.len());
    for item in &prop.sort_items {
        let is_item = |key: &Column| key.unique_id == item.col.unique_id;
        let position = left_join_keys
            .iter()
            .zip(&right_join_keys)
            .position(|(left, right)| is_item(left) || is_item(right))?;
        // If the output wants the order of the inner side. We should reject it since we might add null-extend rows of that side.
        if (p.join_type == LogicalJoinType::LeftOuter && is_item(&right_join_keys[position]))
            || (p.join_type == LogicalJoinType::RightOuter && is_item(&left_join_keys[position]))
        {
            return None;
        }
        if !offsets.contains(&position) {
            offsets.push(position);
        }
    }
    // Generate the enforced sort merge join
    let mut keys = (
        get_new_join_keys_by_offsets(&left_join_keys, &offsets),
        get_new_join_keys_by_offsets(&right_join_keys, &offsets),
    );
    let mut new_null_eq = get_new_null_eq_by_offsets(&is_null_eq, &offsets);
    let mut other_conditions = p.other_conditions.clone();
    if !check_join_key_collation(&keys.0, &keys.1) {
        // if the join keys' collation are conflicted, we use the empty join key
        // and move EqualConditions to OtherConditions.
        keys = Default::default();
        new_null_eq = Vec::new();
        other_conditions.extend(p.equal_conditions.iter().cloned().map(Expression::from));
    }
    let child_prop = |keys: &[Column]| {
        Some(PhysicalProperty {
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::new(TaskType::Root, keys, desc, f64::MAX, true)
        })
    };
    let child_props = vec![child_prop(&keys.0), child_prop(&keys.1)];
    let mut merge_join = new_physical_merge_join(p, prop, keys, new_null_eq, other_conditions, ctx);
    merge_join.base.set_children_req_props(child_props);
    Some(PhysicalPlan::MergeJoin(PlanBox::new(merge_join)))
}

/// Go `ShouldSkipHashJoin`.
#[must_use]
pub fn should_skip_hash_join(p: &LogicalJoin, ctx: &ExhaustContext<'_>) -> bool {
    if p.prefer_any(&[join_hint_flags::NO_HASH_JOIN]) {
        return true;
    }
    tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_HASH_JOIN);
    !ctx.sctx.enable_hash_join()
}

/// Go `moveEqualToOtherConditions`: the other conditions, and the equal
/// conditions no merge key covers.
fn move_equal_to_other_conditions(p: &LogicalJoin, offsets: &[usize]) -> Vec<Expression> {
    let uncovered = p.equal_conditions.iter().enumerate().filter(|(index, _)| !offsets.contains(index));
    p.other_conditions
        .iter()
        .cloned()
        .chain(uncovered.map(|(_, condition)| Expression::from(condition.clone())))
        .collect()
}

/// Go `isSortPropCompatibleWithJoinKeys`: leading join keys fixed to a
/// single value (`constant_cols`) can be skipped when matching the required
/// order.
fn is_sort_prop_compatible_with_join_keys(
    sort_items: &[SortItem],
    join_keys: &[Column],
    constant_cols: &FastIntSet,
) -> bool {
    let mut key_pos = 0;
    for item in sort_items {
        let mut matched = false;
        while key_pos < join_keys.len() {
            if item.col.unique_id == join_keys[key_pos].unique_id {
                key_pos += 1;
                matched = true;
                break;
            }
            if constant_cols.has(join_keys[key_pos].unique_id) {
                key_pos += 1;
                continue;
            }
            return false;
        }
        if !matched {
            return false;
        }
    }
    true
}

/// Go `getNewJoinKeysByOffsets`: the keys at `offsets`, then the others.
fn get_new_join_keys_by_offsets(old_join_keys: &[Column], offsets: &[usize]) -> Vec<Column> {
    in_offset_order(old_join_keys, offsets)
}

/// Go `getNewNullEQByOffsets`.
fn get_new_null_eq_by_offsets(old_null_eq: &[bool], offsets: &[usize]) -> Vec<bool> {
    in_offset_order(old_null_eq, offsets)
}

fn in_offset_order<T: Clone>(items: &[T], offsets: &[usize]) -> Vec<T> {
    let others = (0..items.len()).filter(|index| !offsets.contains(index));
    offsets.iter().copied().chain(others).map(|index| items[index].clone()).collect()
}

/// Go `checkJoinKeyCollation`: string keys of different charsets or
/// collations sort differently.
fn check_join_key_collation(left_keys: &[Column], right_keys: &[Column]) -> bool {
    left_keys.iter().zip(right_keys).all(|(left, right)| {
        let (Some(left), Some(right)) = (left.get_static_type(), right.get_static_type()) else {
            return true;
        };
        left.eval_type() != EvalType::String
            || right.eval_type() != EvalType::String
            || (left.charset() == right.charset() && left.collation_name() == right.collation_name())
    })
}

/// Go `findMaxPrefixLen`: the longest prefix of `keys` any candidate order
/// starts with.
fn find_max_prefix_len(candidates: &[Vec<Column>], keys: &[Column]) -> usize {
    candidates
        .iter()
        .map(|candidate| {
            keys.iter()
                .zip(candidate)
                .take_while(|(key, col)| key.unique_id == col.unique_id)
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// Go `CalcChildExpectedCnt` (`physical_utils.go`): what a join or apply asks
/// of its outer child when the parent wants fewer rows than the operator
/// estimates. Unbounded unless `expected_cnt` is below the operator's own
/// estimate (or, under the ordering penalty with
/// `tidb_opt_ordering_index_selectivity_ratio` set, below the child's), then
/// the child's rows scaled in the same proportion plus the ordered rows that
/// must be read before the first match.
#[must_use]
pub fn calc_child_expected_cnt(
    ctx: &ExhaustContext<'_>,
    expected_cnt: f64,
    apply_ordering_penalty: bool,
    child_rows: f64,
    estimated_rows: f64,
) -> f64 {
    let ratio = if apply_ordering_penalty {
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
        ctx.sctx.opt_ordering_idx_sel_ratio().max(0.0)
    } else {
        0.0
    };
    if expected_cnt < estimated_rows
        || (ratio > 0.0 && child_rows > estimated_rows && expected_cnt < child_rows && estimated_rows > 0.0)
    {
        let rows_to_meet_first = ((child_rows - estimated_rows) * ratio).max(0.0);
        return child_rows * (expected_cnt / estimated_rows) + rows_to_meet_first;
    }
    f64::MAX
}

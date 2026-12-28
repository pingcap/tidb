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

//! Go `pkg/planner/core/rule_inject_extra_projection.go` — the postOptimize
//! projection re-injection (`InjectExtraProjection`), which Go runs AFTER
//! `eliminatePhysicalProjection` so the final physical tree carries the
//! purposeful projections that elimination removed:
//!
//! * a projection below a hash/stream aggregate when any aggregate argument,
//!   order-by item, or group-by item is a scalar function (vectorized
//!   evaluation of the scalar inputs, `InjectProjBelowAgg`);
//! * a projection pair around a sort/top-n when an order-by item is a scalar
//!   function (`InjectProjBelowSort`: the bottom projection evaluates it,
//!   the top one prunes the extra column back to the sort's schema);
//! * `TurnNominalSortIntoProj`: an `only_column` nominal sort disappears
//!   (its child already answers the order property); a non-column one
//!   becomes two pass-through projections;
//! * a per-child cast projection below an MPP union (`injectProjBelowUnion`).
//!
//! `refine4NeighbourProj` (`pkg/planner/core/resolve_indices.go:56`) is
//! ported beside them: neighbouring projections must not keep redundant
//! pass-through columns, and the union-find over each column's output
//! positions is what keeps the referenced `Index` fields consistent.
//!
//! # The TiFlash table plan
//!
//! Go's `projInjector.inject` recurses into a TiFlash `PhysicalTableReader`'s
//! table plan too, where the MPP aggregates and unions live.

use tidb_expression_aggregation::ByItems;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::NoColumns;

use tidb_planner_core_base::ColumnIdAllocator;
use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalPlan, PhysicalProjection, PlanBox};
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_cardinality::derive_stats::{ScaleByExpectCnt, StatsInfo};

/// The allocators and stats context Go reaches through `plan.SCtx()`.
pub struct InjectContext<'a> {
    /// Go `SCtx().GetExprCtx()`.
    pub expr_ctx: &'a dyn tidb_exprctx::Columns,
    /// Go `SCtx().GetSessionVars().GetPlanID()` — the plan id allocator.
    pub plan_ids: &'a PlanIdAllocator,
    /// Go `SCtx().GetSessionVars().AllocPlanColumnID()`.
    pub column_ids: &'a ColumnIdAllocator,
    /// The session's stats skew ratio, which the Rust
    /// `StatsInfo::scale_by_expect_cnt` threads alongside Go's expected
    /// count.
    pub skew_ratio: f64,
}

/// Go `InjectExtraProjection` (`rule_inject_extra_projection.go:39`).
///
/// The bridge entry point: it owns the allocators and carries the same
/// `skew_ratio = 1.0` the wired search context uses.
#[must_use]
pub fn inject_extra_projection(
    expr_ctx: &dyn tidb_exprctx::Columns,
    plan: PhysicalPlan,
    plan_ids: &PlanIdAllocator,
    column_ids: &ColumnIdAllocator,
) -> PhysicalPlan {
    let mut disabled = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/DisableProjectionPostOptimization", |value| disabled = value.bool());
    if disabled {
        return plan;
    }
    let ctx = InjectContext {
        expr_ctx,
        plan_ids,
        column_ids,
        skew_ratio: 1.0,
    };
    inject(&ctx, plan)
}

/// Go `projInjector.inject` (`rule_inject_extra_projection.go:57`): recurse
/// into every child first, then apply the per-operator injection.
fn inject(ctx: &InjectContext<'_>, plan: PhysicalPlan) -> PhysicalPlan {
    let mut plan = plan;
    let children = plan.base_mut().take_children();
    plan.base_mut().set_children(
        children
            .into_iter()
            .map(|child| inject(ctx, child))
            .collect(),
    );

    if let PhysicalPlan::TableReader(reader) = &mut plan {
        if reader.store_type == tidb_kv::store_type::StoreType::TiFlash {
            if let Some(table_plan) = reader.table_plan.take() {
                reader.table_plan = Some(inject(ctx, table_plan));
            }
        }
    }

    match plan {
        PhysicalPlan::HashAgg(agg) => inject_proj_below_agg(ctx, PlanBox::into_inner(agg)),
        PhysicalPlan::StreamAgg(agg) => inject_proj_below_stream_agg(ctx, PlanBox::into_inner(agg)),
        PhysicalPlan::Sort(sort) => inject_proj_below_sort(ctx, PhysicalPlan::Sort(sort)),
        PhysicalPlan::TopN(topn) => inject_proj_below_sort(ctx, PhysicalPlan::TopN(topn)),
        PhysicalPlan::NominalSort(nominal) => turn_nominal_sort_into_proj(ctx, PlanBox::into_inner(nominal)),
        PhysicalPlan::UnionAll(union_all) => inject_proj_below_union(ctx, PlanBox::into_inner(union_all)),
        other => other,
    }
}

/// Go `injectProjBelowUnion` (`rule_inject_extra_projection.go:84`): an MPP
/// union casts each child's columns whose type (or nullability) differs
/// from the union's, through a projection over that child.
fn inject_proj_below_union(
    ctx: &InjectContext<'_>,
    mut union_all: tidb_planner_core_operator_physicalop::PhysicalUnionAll,
) -> PhysicalPlan {
    if !union_all.mpp {
        return PhysicalPlan::UnionAll(PlanBox::new(union_all));
    }
    let union_schema = union_all.base.base.schema().cloned().expect("a union has a schema");
    let children = union_all.base.take_children();
    let children = children
        .into_iter()
        .map(|ch| {
            let ch_schema = ch.schema().cloned().expect("a union child has a schema");
            let mut exprs = Vec::with_capacity(ch_schema.columns.len());
            let mut need_change = false;
            for (i, dst_col) in union_schema.columns.iter().enumerate() {
                let dst_type = dst_col.ret_type.as_deref().expect("a union column has a type");
                let mut src_col = ch_schema.columns[i].clone();
                src_col.index = i as i64;
                let src_type = src_col.ret_type.as_deref().expect("a union child column has a type");
                let not_null = |ft: &tidb_datatype::FieldType| ft.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL);
                if !src_type.equal(dst_type) || not_null(dst_type) != not_null(src_type) {
                    // Go's `BuildCastFunction4Union` cannot fail.
                    exprs.push(
                        tidb_expr::wrap_cast::build_cast_function_4_union(&tidb_expr::wrap_cast::ColumnsBuildContext(ctx.expr_ctx), Expression::Column(src_col), dst_type.clone())
                            .expect("BuildCastFunction4Union builds the cast"),
                    );
                    need_change = true;
                } else {
                    exprs.push(Expression::Column(src_col));
                }
            }
            if !need_change {
                return ch;
            }
            let projection = PhysicalProjection::over(ch, exprs, union_schema.clone(), 0, ctx.plan_ids);
            PhysicalPlan::Projection(PlanBox::new(projection))
        })
        .collect();
    union_all.base.set_children(children);
    PhysicalPlan::UnionAll(PlanBox::new(union_all))
}

/// Go `InjectProjBelowAgg` (`rule_inject_extra_projection.go:119`) for both
/// aggregate flavors. If every aggregate argument, order-by item, and
/// group-by item is a column or constant, the aggregate answers unchanged.
fn inject_proj_below_agg(
    ctx: &InjectContext<'_>,
    mut agg: tidb_planner_core_operator_physicalop::PhysicalHashAgg,
) -> PhysicalPlan {
    // Go `coreusage.WrapCastForAggFuncs(exprCtx, aggFuncs)` — best-effort
    // argument casts, exactly as Go runs them unconditionally here.
    let _ = tidb_planner_coreusage::wrap_cast_for_agg_funcs(&NoColumns, &mut agg.agg_funcs);

    let mut has_scalar_func = false;
    for func in &agg.agg_funcs {
        has_scalar_func = has_scalar_func
            || func
                .args()
                .iter()
                .any(|arg| matches!(arg, Expression::ScalarFunction(_)));
        has_scalar_func = has_scalar_func
            || func
                .order_by_items
                .iter()
                .any(|item| matches!(item.expr, Expression::ScalarFunction(_)));
    }
    if !has_scalar_func {
        has_scalar_func = agg
            .group_by_items
            .iter()
            .any(|item| matches!(item, Expression::ScalarFunction(_)));
    }
    if !has_scalar_func {
        return PhysicalPlan::HashAgg(PlanBox::new(agg));
    }

    let mut proj_exprs: Vec<Expression> = Vec::new();
    let mut proj_schema_cols: Vec<Column> = Vec::new();
    let mut cursor = 0usize;

    for func in &mut agg.agg_funcs {
        for i in 0..func.base.args.len() {
            if matches!(func.base.args[i], Expression::Constant(_)) {
                continue;
            }
            let Some(ret_type) = func.base.args[i].static_type().cloned() else {
                continue;
            };
            proj_exprs.push(func.base.args[i].clone());
            let mut new_arg = Column::new(ctx.column_ids.alloc(), ret_type);
            new_arg.index = cursor as i64;
            proj_schema_cols.push(new_arg.clone());
            func.base.args[i] = Expression::Column(new_arg);
            cursor += 1;
        }
        for by_item in &mut func.order_by_items {
            if matches!(by_item.expr, Expression::Constant(_)) {
                continue;
            }
            let idx = proj_exprs.iter().position(|a| a.equal(&by_item.expr));
            if let Some(idx) = idx {
                by_item.expr = Expression::Column(proj_schema_cols[idx].clone());
            } else {
                let Some(ret_type) = by_item.expr.static_type().cloned() else {
                    continue;
                };
                proj_exprs.push(by_item.expr.clone());
                let mut new_arg = Column::new(ctx.column_ids.alloc(), ret_type);
                new_arg.index = cursor as i64;
                proj_schema_cols.push(new_arg.clone());
                by_item.expr = Expression::Column(new_arg);
                cursor += 1;
            }
        }
    }

    for item in &mut agg.group_by_items {
        if matches!(item, Expression::Constant(_)) {
            continue;
        }
        let idx = proj_exprs.iter().position(|a| a.equal(item));
        if let Some(idx) = idx {
            *item = Expression::Column(proj_schema_cols[idx].clone());
        } else {
            let Some(ret_type) = item.static_type().cloned() else {
                continue;
            };
            proj_exprs.push(item.clone());
            let mut new_arg = Column::new(ctx.column_ids.alloc(), ret_type);
            new_arg.index = cursor as i64;
            proj_schema_cols.push(new_arg.clone());
            *item = Expression::Column(new_arg);
            cursor += 1;
        }
    }

    let block_offset = agg.base.base.query_block_offset();
    let child_prop = agg.base.child_req_prop(0).cloned().unwrap_or_default();
    let child = only_child(&mut agg.base);
    let stats = child
        .stats_shared()
        .map(|stats| stats.scale_by_expect_cnt(child_prop.expected_cnt, ctx.skew_ratio));
    let mut proj = init_projection(ctx, block_offset, stats, Some(child_prop), proj_exprs);
    proj.base.base.set_schema(Some(Schema::new(proj_schema_cols)));
    proj.base.set_children(vec![child]);
    agg.base.set_children(vec![PhysicalPlan::Projection(PlanBox::new(proj))]);
    PhysicalPlan::HashAgg(PlanBox::new(agg))
}

/// Go routes `PhysicalStreamAgg` to the same `InjectProjBelowAgg`; the port
/// converts the node into the hash-agg struct it shares fields with (the
/// base — and therefore the operator type string — moves unchanged).
fn inject_proj_below_stream_agg(
    ctx: &InjectContext<'_>,
    agg: tidb_planner_core_operator_physicalop::PhysicalStreamAgg,
) -> PhysicalPlan {
    let hash_like = tidb_planner_core_operator_physicalop::PhysicalHashAgg {
        base: agg.base,
        agg_funcs: agg.agg_funcs,
        group_by_items: agg.group_by_items,
        ..Default::default()
    };
    match inject_proj_below_agg(ctx, hash_like) {
        PhysicalPlan::HashAgg(rebuilt) => {
            let rebuilt = PlanBox::into_inner(rebuilt);
            PhysicalPlan::StreamAgg(PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalStreamAgg {
                base: rebuilt.base,
                agg_funcs: rebuilt.agg_funcs,
                group_by_items: rebuilt.group_by_items,
            }))
        }
        other => other,
    }
}

/// Go `InjectProjBelowSort` (`rule_inject_extra_projection.go:227`): extract
/// the scalar functions of the order-by items into a projection below the
/// sort/top-n, and add a top projection to prune the extra column back to
/// the sort's schema.
fn inject_proj_below_sort(ctx: &InjectContext<'_>, mut p: PhysicalPlan) -> PhysicalPlan {
    let order_by_items = match &mut p {
        PhysicalPlan::Sort(sort) => &mut sort.by_items,
        PhysicalPlan::TopN(topn) => &mut topn.by_items,
        _ => return p,
    };
    if !order_by_items.iter().any(|item| matches!(item.expr, Expression::ScalarFunction(_))) {
        return p;
    }
    let mut order_by_items = std::mem::take(order_by_items);
    let p_schema = p.schema().cloned().unwrap_or_default();
    let block_offset = p.base().base.query_block_offset();
    // Go makes the top projection first, which takes the smaller plan id.
    let mut top_proj = init_projection(ctx, block_offset, p.stats_shared().cloned(), None, pass_through(&p_schema));

    let bottom_proj = eval_order_by_items(ctx, block_offset, p.base_mut(), &mut order_by_items);
    // Go: refine4NeighbourProj(topProj, bottomProj).
    refine_4_neighbour_proj_exprs(&mut top_proj.exprs, &bottom_proj.exprs);
    p.base_mut().set_children(vec![PhysicalPlan::Projection(PlanBox::new(bottom_proj))]);
    match &mut p {
        PhysicalPlan::Sort(sort) => sort.by_items = order_by_items,
        PhysicalPlan::TopN(topn) => topn.by_items = order_by_items,
        _ => unreachable!("matched above"),
    }

    top_proj.base.base.set_schema(Some(p_schema));
    top_proj.base.set_children(vec![p]);
    PhysicalPlan::Projection(PlanBox::new(top_proj))
}

/// Go `TurnNominalSortIntoProj` (`rule_inject_extra_projection.go:292`): a
/// sort over an input that is already ordered. Over plain columns it
/// disappears; else its order-by items are still evaluated, which checks them
/// for being out of bounds (issue #11653).
fn turn_nominal_sort_into_proj(
    ctx: &InjectContext<'_>,
    mut nominal: tidb_planner_core_operator_physicalop::NominalSort,
) -> PhysicalPlan {
    if nominal.only_column {
        return only_child(&mut nominal.base);
    }
    let block_offset = nominal.base.base.query_block_offset();
    let child_prop = nominal.base.child_req_prop(0).cloned().unwrap_or_default();
    let bottom_proj = eval_order_by_items(ctx, block_offset, &mut nominal.base, &mut nominal.by_items);

    let child_schema = bottom_proj.base.children()[0].schema().cloned().unwrap_or_default();
    let stats = bottom_proj.base.base.stats_shared().cloned();
    let mut top_proj = init_projection(ctx, block_offset, stats, Some(child_prop), pass_through(&child_schema));
    // Go: refine4NeighbourProj(topProj, bottomProj).
    refine_4_neighbour_proj_exprs(&mut top_proj.exprs, &bottom_proj.exprs);
    top_proj.base.base.set_schema(Some(child_schema));
    top_proj.base.set_children(vec![PhysicalPlan::Projection(PlanBox::new(bottom_proj))]);
    PhysicalPlan::Projection(PlanBox::new(top_proj))
}

/// Go `p.Children()[0]`, taken out of the operator.
fn only_child(base: &mut BasePhysicalPlan) -> PhysicalPlan {
    base.take_children().into_iter().next().expect("the operator has one child")
}

/// The columns of `schema`, each by its position.
fn pass_through(schema: &Schema) -> Vec<Expression> {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(index, col)| {
            let mut col = col.clone();
            col.index = index as i64;
            Expression::Column(col)
        })
        .collect()
}

/// Go `PhysicalProjection{Exprs: exprs}.Init(...)`.
fn init_projection(
    ctx: &InjectContext<'_>,
    block_offset: i32,
    stats: Option<tidb_hack::shared::Shared<StatsInfo>>,
    child_prop: Option<tidb_planner_property::PhysicalProperty>,
    exprs: Vec<Expression>,
) -> PhysicalProjection {
    let mut base = BasePhysicalPlan::new(
        ctx.plan_ids,
        tidb_planner_core_operator_logicalop::LogicalProjection::TYPE,
        block_offset,
    );
    base.base.set_stats_shared(stats);
    base.set_children_req_props(vec![child_prop]);
    PhysicalProjection {
        base,
        exprs,
        calculate_no_delay: false,
        avoid_column_evaluator: false,
    }
}

/// The bottom projection of Go's `InjectProjBelowSort` and
/// `TurnNominalSortIntoProj`, over the child it takes from the sort: the
/// child's own columns, then one fresh column for each scalar order-by item,
/// which the item then refers to.
fn eval_order_by_items(
    ctx: &InjectContext<'_>,
    block_offset: i32,
    sort: &mut BasePhysicalPlan,
    order_by_items: &mut [ByItems],
) -> PhysicalProjection {
    let child_plan = only_child(sort);
    let mut schema = child_plan.schema().cloned().unwrap_or_default();
    let mut exprs = pass_through(&schema);
    for (index, col) in schema.columns.iter_mut().enumerate() {
        col.index = index as i64;
    }
    for item in order_by_items {
        if !matches!(item.expr, Expression::ScalarFunction(_)) {
            continue;
        }
        let Some(ret_type) = item.expr.static_type().cloned() else {
            continue;
        };
        let mut new_arg = Column::new(ctx.column_ids.alloc(), ret_type);
        new_arg.index = schema.columns.len() as i64;
        schema.columns.push(new_arg.clone());
        exprs.push(std::mem::replace(&mut item.expr, Expression::Column(new_arg)));
    }
    // Go: refine4NeighbourProj(bottomProj, origChildProj).
    if let PhysicalPlan::Projection(orig_child_proj) = &child_plan {
        refine_4_neighbour_proj_exprs(&mut exprs, &orig_child_proj.exprs);
    }

    let child_prop = sort.child_req_prop(0).cloned().unwrap_or_default();
    let stats = child_plan
        .stats_shared()
        .map(|stats| stats.scale_by_expect_cnt(child_prop.expected_cnt, ctx.skew_ratio));
    let mut bottom_proj = init_projection(ctx, block_offset, stats, Some(child_prop), exprs);
    bottom_proj.base.base.set_schema(Some(schema));
    bottom_proj.base.set_children(vec![child_plan]);
    bottom_proj
}

/// Go `refine4NeighbourProj` (`resolve_indices.go:56`): given a projection's
/// expressions and its child projection's expressions, rewrite the projection
/// column references' `Index` through a union-find over the child's output
/// positions, so duplicated pass-through columns stay consistent.
fn refine_4_neighbour_proj_exprs(exprs: &mut [Expression], child_proj_exprs: &[Expression]) {
    // map: child column Index -> the positions that output it.
    let mut input_idx_to_output_idxes: std::collections::BTreeMap<i64, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (i, expr) in child_proj_exprs.iter().enumerate() {
        if let Expression::Column(col) = expr {
            input_idx_to_output_idxes
                .entry(col.index)
                .or_default()
                .push(i);
        }
    }
    let mut union_set = DisjointSet::new(child_proj_exprs.len());
    for output_idxes in input_idx_to_output_idxes.values() {
        if output_idxes.len() <= 1 {
            continue;
        }
        for i in 1..output_idxes.len() {
            union_set.union(output_idxes[0], output_idxes[i]);
        }
    }
    for expr in exprs.iter_mut() {
        if let Expression::Column(col) = expr {
            let index = col.index;
            if index >= 0 && (index as usize) < union_set.len() {
                col.index = union_set.find(index as usize) as i64;
            }
        }
    }
}

/// Go `disjointset.IntSet` (`pkg/util/disjointset/int_set.go`), the small
/// union-find `refine4NeighbourProj` needs.
struct DisjointSet {
    parent: Vec<usize>,
}

impl DisjointSet {
    fn new(n: usize) -> Self {
        Self {
            parent: (0..n).collect(),
        }
    }

    fn len(&self) -> usize {
        self.parent.len()
    }

    fn find(&mut self, x: usize) -> usize {
        let mut root = x;
        while self.parent[root] != root {
            root = self.parent[root];
        }
        let mut cur = x;
        while self.parent[cur] != root {
            let next = self.parent[cur];
            self.parent[cur] = root;
            cur = next;
        }
        root
    }

    fn union(&mut self, a: usize, b: usize) {
        let root_a = self.find(a);
        let root_b = self.find(b);
        if root_a != root_b {
            self.parent[root_b] = root_a;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalTableDual};
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expression_aggregation::{AggFuncDesc, AggFunctionMode};

    fn column(id: i64) -> Column {
        Column::new(id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn col_expr(id: i64) -> Expression {
        Expression::Column(column(id))
    }

    fn plus(a: i64, b: i64) -> Expression {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "plus",
            FieldType::new(FieldTypeCode::LongLong),
            vec![col_expr(a), col_expr(b)],
        ).unwrap()
    }

    fn dual(allocator: &PlanIdAllocator, schema_columns: Vec<Column>) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::new(allocator, "Dual", 1);
        base.base.set_schema(Some(Schema::new(schema_columns)));
        PhysicalPlan::TableDual(PlanBox::new(PhysicalTableDual::new(base, 1)))
    }

    fn agg_node(
        allocator: &PlanIdAllocator,
        agg_funcs: Vec<AggFuncDesc>,
        group_by_items: Vec<Expression>,
        child: PhysicalPlan,
    ) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::new(allocator, "HashAgg", 1);
        let outputs = (0..agg_funcs.len())
            .map(|offset| column(200 + offset as i64))
            .collect::<Vec<Column>>();
        base.base.set_schema(Some(Schema::new(outputs)));
        base.set_children(vec![child]);
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        PhysicalPlan::HashAgg(PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashAgg {
            base,
            agg_funcs: agg_funcs.into(),
            group_by_items: group_by_items.into(),
            ..Default::default()
        }))
    }

    fn sum(arg: Expression) -> AggFuncDesc {
        AggFuncDesc {
            base: tidb_expression_aggregation::BaseFuncDesc {
                name: "sum".into(),
                args: vec![arg].into(),
                ret_type: FieldType::new(FieldTypeCode::LongLong),
            },
            mode: AggFunctionMode::Complete,
            has_distinct: false,
            order_by_items: Vec::new(),
            grouping_id: 0,
        }
    }

    fn sort_node(
        allocator: &PlanIdAllocator,
        by_items: Vec<tidb_expression_aggregation::ByItems>,
        child: PhysicalPlan,
    ) -> PhysicalPlan {
        let schema = child.schema().cloned().unwrap_or_default();
        let mut base = BasePhysicalPlan::new(allocator, "Sort", 1);
        base.base.set_schema(Some(schema));
        base.set_children(vec![child]);
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        PhysicalPlan::Sort(PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSort {
            base,
            by_items,
            is_partial_sort: false,
        }))
    }

    fn by_item(expr: Expression) -> tidb_expression_aggregation::ByItems {
        tidb_expression_aggregation::ByItems::new(expr, false)
    }

    fn shape(plan: &PhysicalPlan) -> String {
        match plan {
            PhysicalPlan::TableDual(_) => "dual".to_owned(),
            PhysicalPlan::Projection(proj) => {
                let inner = proj.base.children().first().map(shape).unwrap_or_default();
                format!("Proj({inner})")
            }
            PhysicalPlan::HashAgg(agg) => format!("HashAgg({})", shape(&agg.base.children()[0])),
            PhysicalPlan::StreamAgg(agg) => {
                format!("StreamAgg({})", shape(&agg.base.children()[0]))
            }
            PhysicalPlan::Sort(sort) => format!("Sort({})", shape(&sort.base.children()[0])),
            PhysicalPlan::TopN(topn) => format!("TopN({})", shape(&topn.base.children()[0])),
            PhysicalPlan::NominalSort(nominal) => {
                format!("NominalSort({})", shape(&nominal.base.children()[0]))
            }
            PhysicalPlan::UnionAll(union_all) => {
                format!("Union({} children)", union_all.base.children().len())
            }
            other => other.tp().to_owned(),
        }
    }

    fn context<'a>(
        plan_ids: &'a PlanIdAllocator,
        column_ids: &'a ColumnIdAllocator,
    ) -> InjectContext<'a> {
        InjectContext {
            expr_ctx: &NoColumns,
            plan_ids,
            column_ids,
            skew_ratio: 1.0,
        }
    }

    #[test]
    fn scalar_agg_argument_gets_a_projection_below_the_aggregate() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        // sum(a + a): the argument is a scalar function.
        let plan = agg_node(&plan_ids, vec![sum(plus(1, 1))], Vec::new(), child);

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "HashAgg(Proj(dual))");
        let PhysicalPlan::HashAgg(agg) = &injected else {
            panic!("root must stay the aggregate");
        };
        // The aggregate argument was rewritten to the projection's output
        // column.
        assert!(matches!(agg.agg_funcs[0].args()[0], Expression::Column(_)));
        let PhysicalPlan::Projection(proj) = &agg.base.children()[0] else {
            panic!("the injected projection must sit between agg and child");
        };
        assert!(matches!(proj.exprs[0], Expression::ScalarFunction(_)));
    }

    #[test]
    fn column_only_aggregate_stays_untouched() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let plan = agg_node(&plan_ids, vec![sum(col_expr(1))], vec![col_expr(1)], child);

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "HashAgg(dual)");
    }

    #[test]
    fn group_by_expression_deduplicates_against_the_aggregate_argument() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1), column(2)]);
        // sum(a) group by a + b: the group-by scalar goes to the projection;
        // sum's column arg does not.
        let plan = agg_node(&plan_ids, vec![sum(col_expr(1))], vec![plus(1, 2)], child);

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "HashAgg(Proj(dual))");
        let PhysicalPlan::HashAgg(agg) = &injected else {
            panic!("root must stay the aggregate");
        };
        assert!(matches!(agg.group_by_items[0], Expression::Column(_)));
        let PhysicalPlan::Projection(proj) = &agg.base.children()[0] else {
            panic!("the injected projection must sit between agg and child");
        };
        // Projection exprs: [a, a + b].
        assert_eq!(proj.exprs.len(), 2);
        assert!(matches!(proj.exprs[1], Expression::ScalarFunction(_)));
    }

    #[test]
    fn scalar_order_by_item_wraps_the_sort_in_two_projections() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let plan = sort_node(&plan_ids, vec![by_item(plus(1, 1))], child);

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "Proj(Sort(Proj(dual)))");
        let PhysicalPlan::Projection(top) = &injected else {
            panic!("the sort must be wrapped in a top projection");
        };
        // The top projection prunes back to the sort's schema (one column).
        assert_eq!(top.exprs.len(), 1);
    }

    #[test]
    fn column_order_by_item_leaves_the_sort_untouched() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let plan = sort_node(&plan_ids, vec![by_item(col_expr(1))], child);

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "Sort(dual)");
    }

    #[test]
    fn column_only_nominal_sort_disappears() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let mut base = BasePhysicalPlan::new(&plan_ids, "NominalSort", 1);
        base.base
            .set_schema_shared(Some(child.schema_shared().cloned().unwrap_or_default()));
        base.set_children(vec![child]);
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        let plan = PhysicalPlan::NominalSort(PlanBox::new(tidb_planner_core_operator_physicalop::NominalSort {
            base,
            by_items: vec![tidb_expression_aggregation::ByItems { expr: Expression::Column(column(1)), desc: false, nulls_high: false }],
            only_column: true,
        }));

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "dual");
    }

    #[test]
    fn expression_nominal_sort_becomes_two_pass_through_projections() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let mut base = BasePhysicalPlan::new(&plan_ids, "NominalSort", 1);
        base.base
            .set_schema_shared(Some(child.schema_shared().cloned().unwrap_or_default()));
        base.set_children(vec![child]);
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        let plan = PhysicalPlan::NominalSort(PlanBox::new(tidb_planner_core_operator_physicalop::NominalSort {
            base,
            by_items: vec![tidb_expression_aggregation::ByItems { expr: Expression::Column(column(1)), desc: false, nulls_high: false }],
            only_column: false,
        }));

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "Proj(Proj(dual))");
    }

    #[test]
    fn non_mpp_union_is_untouched() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let mut base = BasePhysicalPlan::new(&plan_ids, "Union", 1);
        base.base
            .set_schema_shared(Some(child.schema_shared().cloned().unwrap_or_default()));
        base.set_children(vec![child.clone(), child]);
        let plan = PhysicalPlan::UnionAll(PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalUnionAll { base, mpp: false }));

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "Union(2 children)");
    }

    #[test]
    fn stream_aggregate_keeps_its_operator_type() {
        let plan_ids = PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let ctx = context(&plan_ids, &column_ids);
        let child = dual(&plan_ids, vec![column(1)]);
        let mut base = BasePhysicalPlan::new(&plan_ids, "StreamAgg", 1);
        base.base.set_schema(Some(Schema::new(vec![column(200)])));
        base.set_children(vec![child]);
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        let plan = PhysicalPlan::StreamAgg(PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalStreamAgg {
            base,
            agg_funcs: vec![sum(plus(1, 1))].into(),
            group_by_items: Vec::new().into(),
        }));

        let injected = inject(&ctx, plan);
        assert_eq!(shape(&injected), "StreamAgg(Proj(dual))");
        assert_eq!(injected.tp(), "StreamAgg");
    }

    #[test]
    fn refine_neighbour_unifies_duplicated_output_positions() {
        // A child projection emitting [c0, c1, c0] (positions 0 and 2 are the
        // same column) and a neighbour referencing c1's column at index 2:
        // the rewrite must keep in-range indices intact.
        let mut exprs = vec![col_expr(9)];
        if let Expression::Column(col) = &mut exprs[0] {
            col.index = 2;
        }
        let child_proj_exprs = vec![
            {
                let mut col = column(10);
                col.index = 0;
                Expression::Column(col)
            },
            {
                let mut col = column(11);
                col.index = 1;
                Expression::Column(col)
            },
            {
                let mut col = column(10);
                col.index = 0;
                Expression::Column(col)
            },
        ];
        refine_4_neighbour_proj_exprs(&mut exprs, &child_proj_exprs);
        // Position 2 belongs to the same group as position 0.
        let Expression::Column(col) = &exprs[0] else {
            panic!("expected a column");
        };
        assert_eq!(col.index, 0);
    }
}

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

//! WRITTEN tests (not transcreated from Go's test files) for the six rules in
//! [`super::rule_push_down_sequence`], [`super::rule_eliminate_unionall_dual_item`],
//! [`super::rule_eliminate_empty_selection`], [`super::rule_resolve_expand`],
//! [`super::rule_result_reorder`] and [`super::rule_derive_topn_from_window`].
//!
//! Go covers every one of them through whole-statement plan strings
//! (`planner/core/casetest`), which needs a parser, a catalogue and a session.
//! These tests assert the same decisions structurally: what each rule DOES to
//! the shape it recognises, what it REFUSES to touch, and that it survives a
//! tree far deeper than a recursive walk would.

use tidb_planner_core_base::PlanTree;
use tidb_model::TableInfoHolder;
use tidb_planner_property::SortItem;

use std::sync::Arc;
use tidb_goruntime::sync::RwLock;

use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_expression_aggregation::{BaseFuncDesc, ByItems, WindowFuncDesc};
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;

use tidb_planner_core_base::PlanIdAllocator;

use tidb_planner_core_base::LogicalJoinType;

use tidb_planner_core_operator_logicalop::aggregation::{LogicalAggregation, AGG_FUNC_MAX};
use tidb_planner_core_operator_logicalop::cte::{CteClass, LogicalCTE};
use tidb_planner_core_operator_logicalop::data_source::DataSource;
use tidb_planner_core_operator_logicalop::expand::LogicalExpand;
use tidb_expr::grouping_sets::{GroupingExprs, GroupingSet, GroupingSets};
use tidb_planner_core_operator_logicalop::join::LogicalJoin;
use tidb_planner_core_operator_logicalop::limit::LogicalLimit;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::rewrite::prune_columns;
use crate::rule::rule_tests::push_down_topn;
use tidb_planner_core_operator_logicalop::plan_context::LogicalOptRule;
use tidb_planner_core_operator_logicalop::plan_context::RuleContext;
use super::rule_aggregation_elimination::AggregationEliminator;
use super::rule_derive_topn_from_window::derive_top_n;
use super::rule_eliminate_empty_selection::eliminate_empty_selection;
use super::rule_eliminate_unionall_dual_item::union_all_eliminate_dual_item;
use super::rule_join_elimination::OuterJoinEliminator;
use tidb_planner_core_rule::rule_max_min_elimination::MaxMinEliminator;
use tidb_planner_core_rule::rule_outer_join_to_semi_join::OuterJoinToSemiJoin;
use super::rule_push_down_sequence::push_down_sequence;
use super::rule_resolve_expand::gen_expand;
use super::rule_result_reorder::result_reorder;
use super::rule_semi_join_rewrite::SemiJoinRewriter;
use super::rule_tests::test_context;
use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
use tidb_planner_core_operator_logicalop::sequence::LogicalSequence;
use tidb_planner_core_operator_logicalop::sort::LogicalSort;
use tidb_planner_core_operator_logicalop::table_dual::LogicalTableDual;
use tidb_planner_core_operator_logicalop::topn::LogicalTopN;
use tidb_planner_core_operator_logicalop::union_all::LogicalUnionAll;
use tidb_planner_core_operator_logicalop::window::{BoundType, FrameBound, FrameType, LogicalWindow, WindowFrame};
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};

/// A tree this deep would abort a recursive walk; see [`tidb_planner_core_operator_logicalop::fold`].
const DEEP: usize = 20_000;

fn int_type() -> FieldType {
    FieldType::new(FieldTypeCode::Long)
}

fn column(id: i64) -> Column {
    let mut col = Column::default();
    col.unique_id = id;
    col.id = id;
    col.ret_type = Some(tidb_datatype::SharedFieldType::new(int_type()));
    col
}

fn schema_of(ids: &[i64]) -> Schema {
    Schema::new(ids.iter().copied().map(column).collect())
}

fn base(allocator: &PlanIdAllocator, tp: &str, schema: Option<Schema>) -> BaseLogicalPlan {
    let mut base = BaseLogicalPlan::new(allocator, tp, 0);
    base.base.set_schema(schema);
    base
}

fn with_children(mut node: LogicalPlan, children: Vec<LogicalPlan>) -> LogicalPlan {
    node.set_children(children);
    node
}

fn data_source(allocator: &PlanIdAllocator, ids: &[i64]) -> LogicalPlan {
    LogicalPlan::DataSource(Box::new(DataSource::new(
        base(allocator, DataSource::TYPE, Some(schema_of(ids))),
        1,
        "t",
    )))
}

fn dual(allocator: &PlanIdAllocator, ids: &[i64], row_count: usize) -> LogicalPlan {
    LogicalPlan::TableDual(Box::new(LogicalTableDual::new(
        base(allocator, LogicalTableDual::TYPE, Some(schema_of(ids))),
        row_count,
    )))
}

fn projection(allocator: &PlanIdAllocator, ids: &[i64], child: LogicalPlan) -> LogicalPlan {
    let exprs = ids.iter().copied().map(|id| Expression::Column(column(id)));
    with_children(
        LogicalPlan::Projection(Box::new(LogicalProjection::new(
            base(allocator, "Projection", Some(schema_of(ids))),
            exprs.collect(),
        ))),
        vec![child],
    )
}

fn selection(
    allocator: &PlanIdAllocator,
    conditions: Vec<Expression>,
    child: LogicalPlan,
) -> LogicalPlan {
    with_children(
        LogicalPlan::Selection(Box::new(LogicalSelection::new(
            base(allocator, "Selection", None),
            conditions,
        ))),
        vec![child],
    )
}

fn sequence(allocator: &PlanIdAllocator, children: Vec<LogicalPlan>) -> LogicalPlan {
    with_children(
        LogicalPlan::Sequence(Box::new(LogicalSequence::new(base(
            allocator,
            LogicalSequence::TYPE,
            None,
        )))),
        children,
    )
}

fn cte(allocator: &PlanIdAllocator) -> LogicalPlan {
    LogicalPlan::CTE(Box::new(LogicalCTE::new(
        base(allocator, LogicalCTE::TYPE, Some(schema_of(&[9]))),
        Arc::new(RwLock::new(CteClass::default())),
    )))
}

/// `col(id) <= value`, the shape `expression.FindUpperBound` recognises.
fn le_const(id: i64, value: i64) -> Expression {
    tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "le",
        int_type(),
        vec![
            Expression::Column(column(id)),
            Expression::Constant(Constant::new(Datum::Int(value), int_type())),
        ],
    ).unwrap()
}

/// A unary chain of `depth` projections above `leaf`, built ITERATIVELY.
fn deep_projection_chain(
    allocator: &PlanIdAllocator,
    depth: usize,
    leaf: LogicalPlan,
) -> LogicalPlan {
    let mut node = leaf;
    for _ in 0..depth {
        node = projection(allocator, &[1], node);
    }
    node
}

fn kind(node: &LogicalPlan) -> &'static str {
    match node {
        LogicalPlan::Sequence(_) => "Sequence",
        LogicalPlan::Projection(_) => "Projection",
        LogicalPlan::Selection(_) => "Selection",
        LogicalPlan::DataSource(_) => "DataSource",
        LogicalPlan::TableDual(_) => "TableDual",
        LogicalPlan::UnionAll(_) => "UnionAll",
        LogicalPlan::Join(_) => "Join",
        LogicalPlan::Sort(_) => "Sort",
        LogicalPlan::TopN(_) => "TopN",
        LogicalPlan::Window(_) => "Window",
        LogicalPlan::Expand(_) => "Expand",
        LogicalPlan::CTE(_) => "CTE",
        _ => "other",
    }
}

// ***************************************************************************
// PushDownSequenceSolver — Go rule #30
// ***************************************************************************

#[test]
fn a_sequence_is_pushed_through_a_unary_operator() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = sequence(
        &allocator,
        vec![
            cte(&allocator),
            projection(&allocator, &[1], data_source(&allocator, &[1])),
        ],
    );

    let out = push_down_sequence(&ctx, plan);

    // Go: "return select->...", i.e. the unary operator floats ABOVE the
    // sequence and the sequence sits directly on the data source.
    assert_eq!(kind(&out), "Projection");
    let inner = &out.children()[0];
    assert_eq!(kind(inner), "Sequence");
    assert_eq!(inner.children().len(), 2);
    assert_eq!(kind(&inner.children()[0]), "CTE");
    assert_eq!(kind(&inner.children()[1]), "DataSource");

    out.dismantle();

    // Go TestPushDownSequenceWithTableDual: a constant-false CTE branch
    // leaves a childless TableDual. Keep this guard on the actual rule owner.
    let plan = sequence(
        &allocator,
        vec![
            cte(&allocator),
            projection(&allocator, &[1], dual(&allocator, &[1], 0)),
        ],
    );
    let out = push_down_sequence(&ctx, plan);
    assert_eq!(kind(&out), "Projection");
    let inner = &out.children()[0];
    assert_eq!(kind(inner), "Sequence");
    assert_eq!(inner.children().len(), 2);
    assert_eq!(kind(&inner.children()[0]), "CTE");
    let LogicalPlan::TableDual(dual) = &inner.children()[1] else {
        panic!("sequence must stop above the childless dual");
    };
    assert_eq!(dual.row_count, 0);
    out.dismantle();
}

#[test]
fn nested_sequences_merge_their_producers_in_order() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let outer_cte = cte(&allocator);
    let inner_cte = data_source(&allocator, &[7]);
    let plan = sequence(
        &allocator,
        vec![
            outer_cte,
            sequence(&allocator, vec![inner_cte, data_source(&allocator, &[1])]),
        ],
    );

    let out = push_down_sequence(&ctx, plan);

    // One sequence, with the OUTER producer first: a producer may only
    // reference the producers before it.
    assert_eq!(kind(&out), "Sequence");
    assert_eq!(out.children().len(), 3);
    assert_eq!(kind(&out.children()[0]), "CTE");
    assert_eq!(kind(&out.children()[1]), "DataSource");
    assert_eq!(kind(&out.children()[2]), "DataSource");
    assert!(!matches!(out.children()[1], LogicalPlan::Sequence(_)));

    out.dismantle();
}

#[test]
fn a_sequence_refuses_to_cross_a_multi_child_operator() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let join = with_children(
        LogicalPlan::Join(Box::new(LogicalJoin::new(
            base(&allocator, "Join", Some(schema_of(&[1, 2]))),
            LogicalJoinType::Inner,
        ))),
        vec![data_source(&allocator, &[1]), data_source(&allocator, &[2])],
    );
    let plan = sequence(&allocator, vec![cte(&allocator), join]);

    let out = push_down_sequence(&ctx, plan);

    // Go's `default` branch with `len(lp.Children()) != 1` attaches and stops.
    assert_eq!(kind(&out), "Sequence");
    assert_eq!(kind(&out.children()[1]), "Join");

    out.dismantle();
}

#[test]
fn a_sequence_travels_a_tree_deeper_than_recursion_survives() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = sequence(
        &allocator,
        vec![
            cte(&allocator),
            deep_projection_chain(&allocator, DEEP, data_source(&allocator, &[1])),
        ],
    );

    let out = push_down_sequence(&ctx, plan);

    assert_eq!(kind(&out), "Projection");
    // The sequence is now at the BOTTOM of the chain, so the tree is one
    // level taller than it was.
    assert_eq!(out.max_depth(), DEEP + 2);
    let mut node = &out;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    assert_eq!(kind(node), "Sequence");

    out.dismantle();
}

// ***************************************************************************
// EliminateUnionAllDualItem — Go rule #31
// ***************************************************************************

#[test]
fn an_empty_union_branch_is_dropped_in_both_of_gos_shapes() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = with_children(
        LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
            &allocator,
            "UnionAll",
            Some(schema_of(&[1])),
        )))),
        vec![
            dual(&allocator, &[1], 0),
            data_source(&allocator, &[1]),
            projection(&allocator, &[1], dual(&allocator, &[1], 0)),
        ],
    );

    let (out, changed) = union_all_eliminate_dual_item(&ctx, plan);

    assert_eq!(kind(&out), "UnionAll");
    assert_eq!(out.children().len(), 1);
    assert_eq!(kind(&out.children()[0]), "DataSource");
    // Go's `flag` is reset to false AFTER the branch drop; only the
    // whole-union replacement reports a change.
    assert!(!changed);

    out.dismantle();
}

#[test]
fn a_union_of_only_empty_branches_becomes_a_dual_that_keeps_the_schema() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = with_children(
        LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
            &allocator,
            "UnionAll",
            Some(schema_of(&[1, 2])),
        )))),
        vec![dual(&allocator, &[1, 2], 0), dual(&allocator, &[1, 2], 0)],
    );

    let (out, changed) = union_all_eliminate_dual_item(&ctx, plan);

    assert!(changed);
    let LogicalPlan::TableDual(replacement) = &out else {
        panic!("an empty union all becomes a dual");
    };
    assert_eq!(replacement.row_count, 0);
    assert_eq!(
        out.schema().map(|schema| schema.columns.len()),
        Some(2),
        "the parent's column references must still resolve"
    );

    out.dismantle();
}

#[test]
fn a_non_empty_dual_branch_is_kept() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = with_children(
        LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
            &allocator,
            "UnionAll",
            Some(schema_of(&[1])),
        )))),
        vec![dual(&allocator, &[1], 1), data_source(&allocator, &[1])],
    );

    let (out, changed) = union_all_eliminate_dual_item(&ctx, plan);

    assert!(!changed);
    assert_eq!(out.children().len(), 2);
    assert_eq!(kind(&out.children()[0]), "TableDual");

    out.dismantle();
}

#[test]
fn a_union_deep_under_a_chain_is_still_reached() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let union = with_children(
        LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
            &allocator,
            "UnionAll",
            Some(schema_of(&[1])),
        )))),
        vec![dual(&allocator, &[1], 0), dual(&allocator, &[1], 0)],
    );
    let plan = deep_projection_chain(&allocator, DEEP, union);

    let (out, changed) = union_all_eliminate_dual_item(&ctx, plan);

    assert!(changed, "the change flag travels all the way up");
    let mut node = &out;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    assert_eq!(kind(node), "TableDual");

    out.dismantle();
}

// ***************************************************************************
// EmptySelectionEliminator — Go rule #32
// ***************************************************************************

#[test]
fn an_empty_selection_below_the_root_is_spliced_out() {
    let allocator = PlanIdAllocator::default();
    let plan = projection(
        &allocator,
        &[1],
        selection(&allocator, Vec::new(), data_source(&allocator, &[1])),
    );

    let out = eliminate_empty_selection(plan);

    assert_eq!(kind(&out), "Projection");
    assert_eq!(kind(&out.children()[0]), "DataSource");

    out.dismantle();
}

#[test]
fn a_selection_with_conditions_is_kept() {
    let allocator = PlanIdAllocator::default();
    let plan = projection(
        &allocator,
        &[1],
        selection(
            &allocator,
            vec![le_const(1, 5)],
            data_source(&allocator, &[1]),
        ),
    );

    let out = eliminate_empty_selection(plan);

    assert_eq!(kind(&out.children()[0]), "Selection");

    out.dismantle();
}

#[test]
fn the_root_selection_is_never_eliminated_and_neither_is_a_chained_one() {
    let allocator = PlanIdAllocator::default();
    // Go tests only CHILDREN, so a root empty selection survives.
    let root_only = eliminate_empty_selection(selection(
        &allocator,
        Vec::new(),
        data_source(&allocator, &[1]),
    ));
    assert_eq!(kind(&root_only), "Selection");
    root_only.dismantle();

    // And `recursivePlan(sel.Children()[0])` skips the test on the selection's
    // own child, so the LOWER of two chained empty selections survives.
    let chained = projection(
        &allocator,
        &[1],
        selection(
            &allocator,
            Vec::new(),
            selection(&allocator, Vec::new(), data_source(&allocator, &[1])),
        ),
    );
    let out = eliminate_empty_selection(chained);
    assert_eq!(kind(&out), "Projection");
    assert_eq!(kind(&out.children()[0]), "Selection");
    assert_eq!(kind(&out.children()[0].children()[0]), "DataSource");

    out.dismantle();
}

#[test]
fn empty_selections_are_eliminated_at_depth() {
    let allocator = PlanIdAllocator::default();
    let mut node = data_source(&allocator, &[1]);
    for _ in 0..DEEP {
        node = projection(&allocator, &[1], selection(&allocator, Vec::new(), node));
    }
    let depth_before = node.max_depth();

    let out = eliminate_empty_selection(node);

    // Every selection but none of the projections is gone.
    assert_eq!(depth_before, 2 * DEEP + 1);
    assert_eq!(out.max_depth(), DEEP + 1);

    out.dismantle();
}

// ***************************************************************************
// ResolveExpand — Go rule #34
// ***************************************************************************

fn expand_with_two_sets(allocator: &PlanIdAllocator, schema: Schema) -> LogicalPlan {
    let mut expand = LogicalExpand::new(base(allocator, LogicalExpand::TYPE, Some(schema)));
    expand.distinct_group_by_col = vec![column(1)];
    expand.distinct_size = 2;
    expand.rollup_grouping_sets = GroupingSets(vec![
        grouping_set(&[1]),
        grouping_set(&[]),
    ]);
    with_children(
        LogicalPlan::Expand(Box::new(expand)),
        vec![data_source(allocator, &[1])],
    )
}

#[test]
fn resolve_expand_generates_one_projection_per_grouping_set() {
    let allocator = PlanIdAllocator::default();
    let plan = projection(
        &allocator,
        &[1],
        expand_with_two_sets(&allocator, schema_of(&[1, 2])),
    );

    let out = gen_expand(plan);

    let LogicalPlan::Expand(expand) = &out.children()[0] else {
        panic!("the expand survives the rule");
    };
    let levels = expand
        .level_exprs
        .as_ref()
        .expect("GenLevelProjections ran");
    assert_eq!(levels.len(), 2);
    // Each level projects the non-generated column plus the grouping id.
    assert_eq!(levels[0].len(), 2);
    // The set that does NOT group by column 1 projects it as a typed NULL.
    assert!(matches!(levels[1][0], Expression::Constant(_)));
    assert!(matches!(levels[0][0], Expression::Column(_)));

    out.dismantle();
}

#[test]
fn a_plan_without_an_expand_is_untouched() {
    let allocator = PlanIdAllocator::default();
    // A schema too narrow to hold the generated columns is Go's other refusal;
    // the level list stays nil.
    let plan = expand_with_two_sets(&allocator, Schema::default());

    let out = gen_expand(plan);

    let LogicalPlan::Expand(expand) = &out else {
        panic!("the expand survives");
    };
    assert!(expand.level_exprs.is_none());

    out.dismantle();
}

#[test]
fn resolve_expand_reaches_an_expand_at_depth() {
    let allocator = PlanIdAllocator::default();
    let plan = deep_projection_chain(
        &allocator,
        DEEP,
        expand_with_two_sets(&allocator, schema_of(&[1, 2])),
    );

    let out = gen_expand(plan);

    let mut node = &out;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    let LogicalPlan::Expand(expand) = node else {
        panic!("the expand is at the bottom of the chain");
    };
    assert_eq!(expand.level_exprs.as_ref().map(Vec::len), Some(2));

    out.dismantle();
}

// ***************************************************************************
// ResultReorder — Go rule #2
// ***************************************************************************

fn sort_over(allocator: &PlanIdAllocator, by: Vec<ByItems>, child: LogicalPlan) -> LogicalPlan {
    let schema = child.schema().cloned();
    with_children(
        LogicalPlan::Sort(Box::new(LogicalSort::new(
            base(allocator, LogicalSort::TYPE, schema),
            by,
        ))),
        vec![child],
    )
}

#[test]
fn a_sort_absorbs_the_output_columns_it_does_not_already_order_by() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = sort_over(
        &allocator,
        vec![ByItems {
            expr: Expression::Column(column(1)),
            desc: true,
            nulls_high: false,
        }],
        // A projection under the sort keeps `extractHandleCol` from finding a
        // handle, so Go orders by every output column.
        projection(&allocator, &[1, 2], data_source(&allocator, &[1, 2])),
    );

    let out = result_reorder(&ctx, plan);

    let LogicalPlan::Sort(sort) = &out else {
        panic!("no sort is injected above an existing one");
    };
    assert_eq!(sort.by_items.len(), 2);
    // The existing item keeps its direction; only the missing column is added.
    assert!(sort.by_items[0].desc);
    assert!(!sort.by_items[1].desc);

    out.dismantle();
}

#[test]
fn a_sort_is_injected_above_the_first_non_keeper() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = selection(
        &allocator,
        vec![le_const(1, 5)],
        with_children(
            LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
                &allocator,
                "UnionAll",
                Some(schema_of(&[1, 2])),
            )))),
            vec![data_source(&allocator, &[1, 2])],
        ),
    );

    let out = result_reorder(&ctx, plan);

    // The keeper stays on top and the sort lands between it and the union.
    assert_eq!(kind(&out), "Selection");
    let injected = &out.children()[0];
    assert_eq!(kind(injected), "Sort");
    let LogicalPlan::Sort(sort) = injected else {
        unreachable!()
    };
    assert_eq!(sort.by_items.len(), 2);
    assert_eq!(kind(&injected.children()[0]), "UnionAll");

    out.dismantle();
}

#[test]
fn a_keeper_chain_that_ends_without_children_is_already_ordered() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = projection(&allocator, &[1], dual(&allocator, &[1], 1));

    let out = result_reorder(&ctx, plan);

    // Go's `completeSort` returns true here, so `injectSort` never runs.
    assert_eq!(kind(&out), "Projection");
    assert_eq!(kind(&out.children()[0]), "TableDual");

    out.dismantle();
}

#[test]
fn the_spine_walk_survives_a_deep_keeper_chain() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = deep_projection_chain(
        &allocator,
        DEEP,
        with_children(
            LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
                &allocator,
                "UnionAll",
                Some(schema_of(&[1])),
            )))),
            vec![data_source(&allocator, &[1])],
        ),
    );

    let out = result_reorder(&ctx, plan);

    assert_eq!(out.max_depth(), DEEP + 3);
    let mut node = &out;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    assert_eq!(kind(node), "Sort");

    out.dismantle();
}

// ***************************************************************************
// DeriveTopNFromWindow — Go rule #19
// ***************************************************************************

fn row_number_window(allocator: &PlanIdAllocator, name: &str, child: LogicalPlan) -> LogicalPlan {
    let mut window = LogicalWindow::new(
        base(allocator, LogicalWindow::TYPE, Some(schema_of(&[1, 2]))),
        vec![WindowFuncDesc {
            base: BaseFuncDesc {
                name: name.into(),
                args: Vec::new().into(),
                ret_type: int_type(),
            },
        }],
    );
    window.order_by = vec![SortItem::new(column(1), true)];
    window.frame = Some(WindowFrame {
        frame_type: FrameType::Rows,
        start: Some(FrameBound {
            bound_type: BoundType::CurrentRow,
            ..FrameBound::default()
        }),
        end: Some(FrameBound {
            bound_type: BoundType::CurrentRow,
            ..FrameBound::default()
        }),
    });
    with_children(LogicalPlan::Window(Box::new(window)), vec![child])
}

#[test]
fn a_row_number_upper_bound_derives_a_topn_under_the_window() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = selection(
        &allocator,
        vec![le_const(2, 5)],
        row_number_window(&allocator, "row_number", data_source(&allocator, &[1])),
    );

    let out = derive_top_n(&ctx, plan);

    // Go: "return select->datasource->topN->window".
    assert_eq!(kind(&out), "Selection");
    let window = &out.children()[0];
    assert_eq!(kind(window), "Window");
    let topn = &window.children()[0];
    assert_eq!(kind(topn), "TopN");
    let LogicalPlan::TopN(derived) = topn else {
        unreachable!()
    };
    assert_eq!(derived.count, 5);
    assert_eq!(derived.offset, 0);
    // The window's ORDER BY becomes the TopN's, direction included.
    assert_eq!(derived.by_items.len(), 1);
    assert!(derived.by_items[0].desc);
    assert_eq!(kind(&topn.children()[0]), "DataSource");

    out.dismantle();
}

/// Go `LogicalSelection.canDerivedTopN`: "Give up if TiFlash is one possible
/// access path of all" -- the TiFlash PATH among `AllPossibleAccessPaths`,
/// not a replica on the table. A replica whose path was not enumerated (the
/// isolation engines exclude TiFlash) still derives the TopN.
#[test]
fn only_an_enumerated_tiflash_path_refuses_the_derivation() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = |paths: Vec<tidb_planner_util::path::SharedAccessPath>| {
        let mut source = data_source(&allocator, &[1]);
        let LogicalPlan::DataSource(ds) = &mut source else {
            unreachable!()
        };
        ds.set_tiflash_replica(Some(tidb_model::TiFlashReplicaInfo {
            count: 1,
            available: true,
            ..Default::default()
        }));
        ds.all_possible_access_paths = paths;
        selection(
            &allocator,
            vec![le_const(2, 5)],
            row_number_window(&allocator, "row_number", source),
        )
    };
    let table = tidb_planner_util::path::AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None);

    let replica_only = derive_top_n(&ctx, plan(vec![table.clone().into()]));
    assert_eq!(kind(&replica_only.children()[0].children()[0]), "TopN");
    replica_only.dismantle();

    let tiflash_path = derive_top_n(
        &ctx,
        plan(vec![table.into(), tidb_planner_util::path::AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiFlash, false, None).into()]),
    );
    assert_eq!(kind(&tiflash_path.children()[0].children()[0]), "DataSource");
    tiflash_path.dismantle();
}

#[test]
fn a_window_function_other_than_row_number_derives_nothing() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = selection(
        &allocator,
        vec![le_const(2, 5)],
        row_number_window(&allocator, "rank", data_source(&allocator, &[1])),
    );

    let out = derive_top_n(&ctx, plan);

    assert_eq!(kind(&out.children()[0]), "Window");
    assert_eq!(kind(&out.children()[0].children()[0]), "DataSource");

    out.dismantle();
}

#[test]
fn two_conditions_or_a_bound_on_the_wrong_column_derive_nothing() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);

    let two_conditions = selection(
        &allocator,
        vec![le_const(2, 5), le_const(1, 9)],
        row_number_window(&allocator, "row_number", data_source(&allocator, &[1])),
    );
    let out = derive_top_n(&ctx, two_conditions);
    assert_eq!(kind(&out.children()[0].children()[0]), "DataSource");
    out.dismantle();

    // Column 1 is not the window's result column, so the bound says nothing
    // about how many rows the window must see.
    let wrong_column = selection(
        &allocator,
        vec![le_const(1, 5)],
        row_number_window(&allocator, "row_number", data_source(&allocator, &[1])),
    );
    let out = derive_top_n(&ctx, wrong_column);
    assert_eq!(kind(&out.children()[0].children()[0]), "DataSource");
}

#[test]
fn the_derivation_walks_past_a_deep_chain_and_respects_allow_derive_topn() {
    let allocator = PlanIdAllocator::default();
    let mut ctx = test_context(&allocator);
    let build = || {
        deep_projection_chain(
            &allocator,
            DEEP,
            selection(
                &allocator,
                vec![le_const(2, 5)],
                row_number_window(&allocator, "row_number", data_source(&allocator, &[1])),
            ),
        )
    };

    let derived = derive_top_n(&ctx, build());
    let mut node = &derived;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    assert_eq!(kind(&node.children()[0].children()[0]), "TopN");
    derived.dismantle();

    // Go's `AllowDeriveTopN` gates the whole recursion.
    ctx.allow_derive_topn = false;
    let untouched = derive_top_n(&ctx, build());
    let mut node = &untouched;
    for _ in 0..DEEP {
        node = &node.children()[0];
    }
    assert_eq!(kind(&node.children()[0].children()[0]), "DataSource");
    untouched.dismantle();
}

// ***************************************************************************
// Child-access panic boundaries — these Go rule bodies index children (or the
// single agg function/argument) directly, so a malformed tree panics instead
// of taking a Rust-only `None`/error refusal.
// ***************************************************************************

#[test]
fn a_projection_branch_without_children_panics_like_gos_direct_index() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = with_children(
        LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(base(
            &allocator,
            "UnionAll",
            Some(schema_of(&[1])),
        )))),
        vec![LogicalPlan::Projection(Box::new(LogicalProjection::new(
            base(&allocator, "Projection", Some(schema_of(&[1]))),
            Vec::new(),
        )))],
    );

    // Go: `proj.Children()[0].(*logicalop.LogicalTableDual)`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        union_all_eliminate_dual_item(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_childless_selection_panics_when_derive_topn_probes_it_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Selection(Box::new(LogicalSelection::new(
        base(&allocator, "Selection", None),
        vec![le_const(2, 5)],
    )));

    // Go `windowIsTopN` reads `p.Children()[0]` unconditionally.
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { derive_top_n(&ctx, plan) }))
            .is_err()
    );
}

#[test]
fn a_window_without_children_panics_at_the_grandchild_probe_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let mut window = row_number_window(&allocator, "row_number", data_source(&allocator, &[1]));
    drop(window.base_mut().take_children());
    let plan = selection(&allocator, vec![le_const(2, 5)], window);

    // Go: `grandChild := child.Children()[0]` before the type assertion.
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { derive_top_n(&ctx, plan) }))
            .is_err()
    );
}

#[test]
fn a_max_min_aggregation_without_a_child_panics_like_gos_direct_index() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let max = tidb_expression_aggregation::AggFuncDesc {
        base: BaseFuncDesc {
            name: AGG_FUNC_MAX.into(),
            args: vec![Expression::Column(column(1))].into(),
            ret_type: int_type(),
        },
        mode: tidb_expression_aggregation::AggFunctionMode::Complete,
        has_distinct: false,
        order_by_items: Vec::new(),
        grouping_id: 0,
    };
    let plan = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
        base(&allocator, "Aggregation", Some(schema_of(&[9]))),
        vec![max],
        Vec::new(),
    )));

    // Go: `f := agg.AggFuncs[0]`, `f.Args[0]`, `child := agg.Children()[0]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        MaxMinEliminator.optimize(&ctx, plan)
    }))
    .is_err());
}

// ***************************************************************************
// Join-family rule boundaries — Go's join elimination, outer-join-to-semi,
// and semi-join-rewrite bodies index children and deref their schemas.
// ***************************************************************************

fn is_null_const(id: i64) -> Expression {
    tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "isnull",
        int_type(),
        vec![Expression::Column(column(id))],
    ).unwrap()
}

fn bare_dual(allocator: &PlanIdAllocator, row_count: usize) -> LogicalPlan {
    LogicalPlan::TableDual(Box::new(LogicalTableDual {
        base: base(allocator, "TableDual", None),
        row_count,
    }))
}

#[test]
fn a_childless_join_panics_when_eliminating_outer_joins_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Join(Box::new(LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1]))),
        LogicalJoinType::LeftOuter,
    )));

    // Go `tryToEliminateOuterJoin` indexes `Children()[1^innerChildIdx]` and
    // `Children()[innerChildIdx]` (`rule_join_elimination.go:99-100`).
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        OuterJoinEliminator.optimize(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_childless_selection_panics_in_outer_join_to_semi_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Selection(Box::new(LogicalSelection::new(
        base(&allocator, "Selection", None),
        vec![is_null_const(1)],
    )));

    // Go `sel.Schema()`/`sel.OutputNames()` index `children[0]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        OuterJoinToSemiJoin.optimize(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_selection_over_a_childless_outer_join_panics_when_converting_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let mut join = LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1, 2]))),
        LogicalJoinType::LeftOuter,
    );
    // Go's early gate requires a non-empty condition set before it indexes
    // the join children.
    join.equal_conditions = vec![tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "eq",
        int_type(),
        vec![Expression::Column(column(1)), Expression::Column(column(2))],
    ).unwrap().into_scalar_function().unwrap().into()];
    let plan = selection(&allocator, vec![is_null_const(1)], LogicalPlan::Join(Box::new(join)));

    // Go `canConvertAntiJoin` indexes `p.Children()[outerChildIdx]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        OuterJoinToSemiJoin.optimize(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_schemaless_left_child_panics_when_rewriting_semi_join_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = RuleContext {
        enable_semi_join_rewrite: true,
        ..test_context(&allocator)
    };
    let plan = LogicalPlan::Join(Box::new(LogicalJoin::new(
        base(&allocator, "Join", None),
        LogicalJoinType::Semi,
    )));
    let join = with_children(
        plan,
        vec![bare_dual(&allocator, 0), data_source(&allocator, &[1])],
    );

    // Go `p.Children()[0].Schema().Clone()` nil-derefs on a schema-less child.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        SemiJoinRewriter.optimize(&ctx, join)
    }))
    .is_err());
}

// ***************************************************************************
// Column-pruning / TopN-pushdown schema boundaries.
// ***************************************************************************

#[test]
fn a_childless_limit_panics_when_pruning_columns_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Limit(Box::new(LogicalLimit::new(
        base(&allocator, "Limit", Some(schema_of(&[9]))),
        0,
        1,
    )));

    // Go `LogicalLimit.PruneColumns` indexes `p.Children()[0]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        prune_columns(&ctx, plan, vec![column(9)])
    }))
    .is_err());
}

#[test]
fn a_topn_over_a_schemaless_projection_panics_when_pushing_down_like_go() {
    let allocator = PlanIdAllocator::default();
    let projection = LogicalPlan::Projection(Box::new(LogicalProjection::new(
        base(&allocator, "Projection", None),
        Vec::new(),
    )));
    let topn = LogicalTopN::new(
        base(&allocator, "TopN", Some(schema_of(&[1]))),
        vec![ByItems::new(Expression::Column(column(1)), false)],
        0,
        1,
    );

    // Go passes the projection's own `p.Schema()` to `ColumnSubstitute`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        push_down_topn(projection, Some(topn))
    }))
    .is_err());
}

// ***************************************************************************
// Aggregation-elimination child/argument boundaries.
// ***************************************************************************

fn distinct_count_column(id: i64) -> tidb_expression_aggregation::AggFuncDesc {
    tidb_expression_aggregation::AggFuncDesc {
        base: tidb_expression_aggregation::BaseFuncDesc {
            name: "count".into(),
            args: vec![Expression::Column(column(id))].into(),
            ret_type: int_type(),
        },
        mode: tidb_expression_aggregation::AggFunctionMode::Complete,
        has_distinct: true,
        order_by_items: Vec::new(),
        grouping_id: 0,
    }
}

#[test]
fn a_childless_distinct_aggregation_panics_when_eliminating_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
        base(&allocator, "Aggregation", Some(schema_of(&[9]))),
        vec![distinct_count_column(1)],
        Vec::new(),
    )));

    // Go `tryToEliminateDistinct` indexes `agg.Children()[0].Schema()` inside
    // the all-column-args branch (`rule_aggregation_elimination.go:111`).
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        AggregationEliminator.optimize(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_childless_grouped_aggregation_panics_at_the_covered_check_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
        base(&allocator, "Aggregation", Some(schema_of(&[9]))),
        vec![tidb_expression_aggregation::AggFuncDesc {
            base: tidb_expression_aggregation::BaseFuncDesc {
                name: "count".into(),
                args: vec![Expression::Column(column(1))].into(),
                ret_type: int_type(),
            },
            mode: tidb_expression_aggregation::AggFunctionMode::Complete,
            has_distinct: false,
            order_by_items: Vec::new(),
            grouping_id: 0,
        }],
        vec![Expression::Column(column(2))],
    )));

    // Go `tryToEliminateAggregation` indexes `agg.Children()[0].Schema()`
    // for the PKOrUK coverage check (`rule_aggregation_elimination.go:69`).
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        AggregationEliminator.optimize(&ctx, plan)
    }))
    .is_err());
}

#[test]
fn a_tested_childless_empty_selection_panics_when_eliminated_like_go() {
    let allocator = PlanIdAllocator::default();
    // Go only tests selections reached as CHILDREN; plant this one under a
    // projection so the walk marks it tested.
    let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(
        base(&allocator, "Selection", None),
        Vec::new(),
    )));
    let projection = LogicalPlan::Projection(Box::new(LogicalProjection::new(
        base(&allocator, "Projection", None),
        Vec::new(),
    )));
    let plan = with_children(projection, vec![selection]);

    // Go `p.SetChild(idx, sel.Children()[0])` indexes directly.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        eliminate_empty_selection(plan)
    }))
    .is_err());
}

#[test]
fn a_childless_sequence_panics_when_collapsing_like_go() {
    let allocator = PlanIdAllocator::default();
    let ctx = test_context(&allocator);
    let plan = LogicalPlan::Sequence(Box::new(LogicalSequence::new(base(
        &allocator,
        LogicalSequence::TYPE,
        None,
    ))));

    // Go reads the sequence's LAST child — `Children()[ChildLen()-1]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        push_down_sequence(&ctx, plan)
    }))
    .is_err());
}

fn grouping_set(ids: &[i64]) -> GroupingSet {
    GroupingSet(vec![GroupingExprs(ids.iter().map(|id| Expression::Column(column(*id))).collect())])
}

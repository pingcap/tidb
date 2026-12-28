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

//! Tests for [`tidb_planner_core_operator_logicalop::rewrite::recursive_derive_stats`], Go's
//! `RecursiveDeriveStats` driver over the per-operator `DeriveStats` bodies.
//!
//! All WRITTEN: Go's coverage of stats derivation is testkit- and
//! golden-file-bound (`cardinality/selectivity_test.go`, planner casetests),
//! none of it reachable from this crate. Each expectation cites the Go rule
//! it checks instead.

use tidb_model::TableInfoHolder;
use tidb_ast::CiString;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::scalar_function::ScalarFunction;
use tidb_expr::schema::Schema;

use tidb_planner_core_cost::SELECTION_FACTOR;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_property::stats_info::StatsInfo;

use tidb_planner_core_operator_logicalop::apply::LogicalApply;
use tidb_planner_core_operator_logicalop::aggregation::LogicalAggregation;
use tidb_planner_core_operator_logicalop::data_source::DataSource;
use tidb_planner_core_operator_logicalop::join::LogicalJoin;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::sort::LogicalSort;
use tidb_planner_core_operator_logicalop::topn::LogicalTopN;
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};

fn column(id: i64) -> Column {
    let mut col = Column::default();
    col.unique_id = id;
    col.ret_type = Some(tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::Long)));
    col
}

fn schema_of(ids: &[i64]) -> Schema {
    Schema::new(ids.iter().map(|id| column(*id)).collect())
}

fn base(allocator: &PlanIdAllocator, tp: &str, schema: Option<Schema>) -> BaseLogicalPlan {
    let mut base = BaseLogicalPlan::new(allocator, tp, 0);
    base.base.set_schema(schema);
    base
}

/// Table statistics as Go's `initStats` attaches them: always with a
/// collection, here the empty one of a table that is not analyzed.
fn table_stats(row_count: f64, ndvs: &[(i64, f64)]) -> StatsInfo {
    let mut coll =
        tidb_planner_property::stats_info::HistColl::new_hist_coll_with_cols_and_idxs(0, row_count as i64, 0, [], []);
    coll.pseudo = true;
    StatsInfo::new(row_count, ndvs.iter().copied()).with_hist_coll(std::sync::Arc::new(coll))
}

/// A `DataSource` whose `table_stats` is already attached, as Go's
/// `initStats` guarantees before any `DeriveStats` runs.
fn stated_source(
    allocator: &PlanIdAllocator,
    ids: &[i64],
    row_count: f64,
    ndvs: &[(i64, f64)],
) -> LogicalPlan {
    let mut source = DataSource::new(base(allocator, "DataSource", Some(schema_of(ids))), 1, "t");
    source.table_stats = Some(table_stats(row_count, ndvs).into());
    LogicalPlan::DataSource(Box::new(source))
}

/// Go `initStats` attaches `PseudoTable`'s collection to an unanalyzed
/// source: every public column and index, with `Idx2ColUniqueIDs` mapped
/// onto the source schema.
fn attach_pseudo_collection(op: &mut DataSource) {
    let schema = op.base.base.schema().expect("source schema").columns.clone();
    let profile = op.table_stats.take().expect("table stats");
    let rows = profile.row_count();
    let columns = op
        .columns
        .iter()
        .zip(&schema)
        .map(|(metadata, column)| {
            (
                column.unique_id,
                tidb_stats::column::Column {
                    info: Some(metadata.clone()),
                    ..tidb_stats::column::Column::default()
                },
            )
        })
        .collect::<Vec<_>>();
    let index_columns = op
        .table_indices()
        .iter()
        .map(|index| {
            let ids = index
                .read().columns
                .iter_deref()
                .map_while(|column| op.schema_column_for_index_column(&column.read()))
                .map(|column| column.unique_id)
                .collect::<Vec<_>>();
            (index.read().id, ids)
        })
        .collect::<Vec<_>>();
    // Go `PseudoTable`'s indexes: each object carries only its `Info`.
    let indexes = op
        .table_indices()
        .iter()
        .map(|index| {

            (
                index.read().id,
                tidb_stats::index::Index {
                    info: Some(index.clone()),
                    histogram: tidb_stats::Histogram {
                        id: index.read().id,
                        ..tidb_stats::Histogram::default()
                    },
                    ..tidb_stats::index::Index::default()
                },
            )
        })
        .collect::<Vec<_>>();
    let mut coll = tidb_planner_property::stats_info::HistColl::new_hist_coll_with_cols_and_idxs(
        0,
        rows as i64,
        0,
        columns,
        indexes,
    );
    coll.pseudo = true;
    for (id, ids) in index_columns {
        if let Some(first) = ids.first() {
            coll.col_unique_id_to_idx_ids.entry(*first).or_default().push(id);
        }
        coll.idx_to_col_unique_ids.insert(id, ids);
    }
    for ids in coll.col_unique_id_to_idx_ids.values_mut() {
        ids.sort_unstable();
    }
    op.table_stats = Some(
        StatsInfo::new(rows, profile.col_ndvs().iter().map(|(id, ndv)| (*id, *ndv)))
            .with_hist_coll(std::sync::Arc::new(coll)).into(),
    );
}

fn derive(plan: &mut LogicalPlan) -> Result<(StatsInfo, bool), tidb_planner_core_base::PlanError> {
    plan.recursive_derive_stats(&[], &crate::stats::CoreDataSourceStats)
}

fn derive_with_group_ndv_skew_ratio(
    plan: &mut LogicalPlan,
    ratio: f64,
    allocator: &PlanIdAllocator,
) -> Result<(StatsInfo, bool), tidb_planner_core_base::PlanError> {
    let mut context = crate::rule::rule_tests::test_context(allocator);
    context.group_ndv_skew_ratio = ratio;
    plan.recursive_derive_stats_with_context(&[], &context)
}

/// `col(left) = col(right)` as the `ScalarFunction` an `EqualCondition`
/// holds.
fn eq_condition(left: i64, right: i64) -> ScalarFunction {
    tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "eq",
        FieldType::new(FieldTypeCode::Long),
        vec![
            Expression::Column(column(left)),
            Expression::Column(column(right)),
        ],
    ).unwrap().into_scalar_function().unwrap()
}

#[test]
fn a_selection_scales_its_source_by_gos_flat_factor() {
    // `LogicalSelection.DeriveStats` (`logical_selection.go`) is a flat
    // `Scale(SelectionFactor)` over the child, and the DataSource's own
    // profile is its (pre-scaled) table stats.
    let allocator = PlanIdAllocator::new();
    let source = stated_source(&allocator, &[1, 2], 100.0, &[(1, 10.0), (2, 50.0)]);
    let mut selection = LogicalPlan::Selection(Box::new(tidb_planner_core_operator_logicalop::selection::LogicalSelection::new(
        base(&allocator, "Selection", None),
        Vec::new(),
    )));
    selection.set_children(vec![source]);

    let (stats, _) = derive(&mut selection).expect("a stated chain derives");
    assert!(
        (stats.row_count() - 100.0 * SELECTION_FACTOR).abs() < f64::EPSILON,
        "Go scales the child's count by SelectionFactor, got {}",
        stats.row_count()
    );
    // The profile was WRITTEN onto both nodes, as every Go body's SetStats
    // does.
    assert!(selection.stats_info().is_some());
    assert!(selection.children()[0].stats_info().is_some());
}

#[test]
fn the_base_body_adopts_the_single_child_for_a_sort() {
    // `logical_sort.go` declares no DeriveStats, so Go runs
    // `BaseLogicalPlan.DeriveStats`'s one-child arm: adopt the child profile
    // unchanged.
    let allocator = PlanIdAllocator::new();
    let source = stated_source(&allocator, &[1], 42.0, &[(1, 7.0)]);
    let mut sort = LogicalPlan::Sort(Box::new(LogicalSort::new(base(&allocator, "Sort", None), Vec::new())));
    sort.set_children(vec![source]);

    let (stats, _) = derive(&mut sort).expect("the base body derives");
    assert!((stats.row_count() - 42.0).abs() < f64::EPSILON);
    assert_eq!(stats.col_ndvs().get(&1).copied(), Some(7.0));
}

#[test]
fn a_topn_clamps_to_its_count_like_gos_derive_limit_stats() {
    // `logical_top_n.go:134`: `DeriveLimitStats(childStats[0], Count)` —
    // the row count caps at the limit and every NDV caps at that count.
    let allocator = PlanIdAllocator::new();
    let source = stated_source(&allocator, &[1], 100.0, &[(1, 50.0)]);
    let mut topn = LogicalPlan::TopN(Box::new(LogicalTopN::new(
        base(&allocator, "TopN", None),
        Vec::new(),
        0,
        5,
    )));
    topn.set_children(vec![source]);

    let (stats, _) = derive(&mut topn).expect("a top-n derives");
    assert!((stats.row_count() - 5.0).abs() < f64::EPSILON);
    assert_eq!(
        stats.col_ndvs().get(&1).copied(),
        Some(5.0),
        "NDV clamps to the limited count"
    );
}

#[test]
fn an_unported_override_still_refuses_by_its_go_name() {
    // The scan overrides remain refused: they bottom out in
    // `deriveStatsByFilter` + the ranger, which is access-path work.
    let allocator = PlanIdAllocator::new();
    let mut scan = LogicalPlan::TableScan(Box::new(tidb_planner_core_operator_logicalop::table_scan::LogicalTableScan::new(base(
        &allocator,
        "TableScan",
        None,
    ))));
    let error = derive(&mut scan).expect_err("an unported override must refuse");
    let rendered = format!("{error:?}");
    assert!(
        rendered.contains("deriveStats4LogicalTableScan"),
        "the error names the Go symbol, got {rendered}"
    );
}

#[test]
fn a_join_reproduces_gos_equal_cond_out_cnt() {
    // `logical_join.go` DeriveStats: for an inner join the row count is
    // `EstimateFullJoinRowCount = leftRows * rightRows / max(leftKeyNDV,
    // rightKeyNDV)` (`cardinality/join.go`, threshold 0). 100 * 200 / max(10,
    // 20) = 1000.
    let allocator = PlanIdAllocator::new();
    let left = stated_source(&allocator, &[1], 100.0, &[(1, 10.0)]);
    let right = stated_source(&allocator, &[11], 200.0, &[(11, 20.0)]);
    let mut join = LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1, 11]))),
        LogicalJoinType::Inner,
    );
    join.equal_conditions = vec![eq_condition(1, 11).into()];
    let mut join = LogicalPlan::Join(Box::new(join));
    join.set_children(vec![left, right]);

    let (stats, _) = derive(&mut join).expect("a keyed inner join derives");
    assert!(
        (stats.row_count() - 1000.0).abs() < f64::EPSILON,
        "Go's full-join estimate is 1000, got {}",
        stats.row_count()
    );
}

#[test]
fn an_anti_semi_converted_from_an_outer_join_keeps_the_outer_joins_estimate() {
    // `rule_outer_join_to_semi_join.go` flips the join type without
    // re-deriving: the cached LEFT OUTER estimate (full-join count floored at
    // the preserved side) survives, neither scaled by SelectionFactor nor
    // reduced to the left row count.
    let allocator = PlanIdAllocator::new();
    let left = stated_source(&allocator, &[1], 100.0, &[(1, 10.0)]);
    let right = stated_source(&allocator, &[11], 200.0, &[(11, 20.0)]);
    let mut join = LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1]))),
        LogicalJoinType::AntiSemi,
    );
    join.preserved_side_unscaled = true;
    join.equal_conditions = vec![eq_condition(1, 11).into()];
    let mut join = LogicalPlan::Join(Box::new(join));
    join.set_children(vec![left, right]);

    let (stats, _) = derive(&mut join).expect("a converted anti-semi derives");
    assert!(
        (stats.row_count() - 1000.0).abs() < f64::EPSILON,
        "the outer join's 1000 rows survive, got {}",
        stats.row_count()
    );
}

#[test]
fn a_join_uses_the_session_group_ndv_skew_ratio() {
    // Go passes RiskGroupNDVSkewRatio through EstimateFullJoinRowCount to
    // EstimateColsNDVWithMatchedLen. With columns at NDV 1000 and 500, the
    // ratio 0 estimate uses 1000; ratio 1 uses 1000 * sqrt(500).
    let derive_join = |ratio| {
        let allocator = PlanIdAllocator::new();
        let left = stated_source(
            &allocator,
            &[1, 2],
            100_000.0,
            &[(1, 1000.0), (2, 500.0)],
        );
        let right = stated_source(
            &allocator,
            &[11, 12],
            100_000.0,
            &[(11, 1000.0), (12, 500.0)],
        );
        let mut join = LogicalJoin::new(
            base(&allocator, "Join", Some(schema_of(&[1, 2, 11, 12]))),
            LogicalJoinType::Inner,
        );
        join.equal_conditions = vec![eq_condition(1, 11).into(), eq_condition(2, 12).into()];
        let mut plan = LogicalPlan::Join(Box::new(join));
        plan.set_children(vec![left, right]);
        derive_with_group_ndv_skew_ratio(&mut plan, ratio, &allocator)
            .expect("the keyed join derives")
            .0
            .row_count()
    };

    let conservative = derive_join(0.0);
    let exponential = derive_join(1.0);
    let expected_conservative = 100_000.0 * 100_000.0 / 1000.0;
    let expected_exponential = 100_000.0 * 100_000.0 / (1000.0 * 500.0_f64.sqrt());
    assert!((conservative - expected_conservative).abs() < 1e-6);
    assert!((exponential - expected_exponential).abs() < 1e-6);
}

#[test]
fn a_group_by_uses_the_session_group_ndv_skew_ratio() {
    let derive_aggregation = |ratio| {
        let allocator = PlanIdAllocator::new();
        let source = stated_source(
            &allocator,
            &[1, 2],
            100_000.0,
            &[(1, 1000.0), (2, 500.0)],
        );
        let mut aggregation = LogicalAggregation::new(
            base(&allocator, "Aggregation", Some(schema_of(&[100]))),
            Vec::new(),
            vec![Expression::Column(column(1)), Expression::Column(column(2))],
        );
        aggregation.base.base.set_schema(Some(schema_of(&[100])));
        let mut plan = LogicalPlan::Aggregation(Box::new(aggregation));
        plan.set_children(vec![source]);
        derive_with_group_ndv_skew_ratio(&mut plan, ratio, &allocator)
            .expect("the grouped aggregation derives")
            .0
            .row_count()
    };

    let conservative = derive_aggregation(0.0);
    let exponential = derive_aggregation(1.0);
    assert!((conservative - 1000.0).abs() < f64::EPSILON);
    assert!((exponential - 1000.0 * 500.0_f64.sqrt()).abs() < 1e-6);
}

#[test]
fn a_multi_column_projection_uses_the_session_group_ndv_skew_ratio() {
    let derive_projection = |ratio| {
        let allocator = PlanIdAllocator::new();
        let source = stated_source(
            &allocator,
            &[1, 2],
            100_000.0,
            &[(1, 1000.0), (2, 500.0)],
        );
        let projection = LogicalProjection::new(
            base(&allocator, "Projection", Some(schema_of(&[100]))),
            vec![Expression::ScalarFunction(eq_condition(1, 2).into())],
        );
        let mut plan = LogicalPlan::Projection(Box::new(projection));
        plan.set_children(vec![source]);
        derive_with_group_ndv_skew_ratio(&mut plan, ratio, &allocator)
            .expect("the projection derives")
            .0
            .col_ndvs()[&100]
    };

    assert!((derive_projection(0.0) - 1000.0).abs() < f64::EPSILON);
    assert!((derive_projection(1.0) - 1000.0 * 500.0_f64.sqrt()).abs() < 1e-6);
}

#[test]
fn a_cartesian_join_multiplies_the_children() {
    // Go: `is_cartesian = (0 == len(p.EqualConditions))`, and
    // `EstimateFullJoinRowCount` returns leftRows * rightRows for it.
    let allocator = PlanIdAllocator::new();
    let left = stated_source(&allocator, &[1], 30.0, &[(1, 3.0)]);
    let right = stated_source(&allocator, &[11], 40.0, &[(11, 4.0)]);
    let join = LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1, 11]))),
        LogicalJoinType::Inner,
    );
    let mut join = LogicalPlan::Join(Box::new(join));
    join.set_children(vec![left, right]);

    let (stats, _) = derive(&mut join).expect("a cartesian join derives");
    assert!((stats.row_count() - 1200.0).abs() < f64::EPSILON);
}

#[test]
fn a_lateral_apply_estimates_explicit_keys_like_a_full_join() {
    // Go `LogicalApply.DeriveStats` uses `EstimateFullJoinRowCount` for a
    // lateral apply with explicit ON keys. This used to stop at the Rust
    // `unported_stats` arm, so the same keyed shape must now derive through
    // the recursive driver: 100 * 200 / max(10, 20) = 1000.
    let allocator = PlanIdAllocator::new();
    let left = stated_source(&allocator, &[1], 100.0, &[(1, 10.0)]);
    let right = stated_source(&allocator, &[11], 200.0, &[(11, 20.0)]);
    let mut apply = LogicalApply::new(
        base(&allocator, "Apply", Some(schema_of(&[1, 11]))),
        LogicalJoinType::Inner,
    );
    apply.is_lateral = true;
    apply.join.equal_conditions = vec![eq_condition(1, 11).into()];
    let mut plan = LogicalPlan::Apply(Box::new(apply));
    plan.set_children(vec![left, right]);

    let (stats, _) = derive(&mut plan).expect("a keyed lateral apply derives");
    assert!((stats.row_count() - 1000.0).abs() < f64::EPSILON);
}

#[test]
fn a_semi_join_takes_the_left_count_under_the_selection_factor() {
    // `logical_join.go`: SemiJoin's count is `leftRows * SelectionFactor`,
    // with every LEFT NDV scaled the same way — the right side contributes
    // no columns.
    let allocator = PlanIdAllocator::new();
    let left = stated_source(&allocator, &[1], 100.0, &[(1, 10.0)]);
    let right = stated_source(&allocator, &[11], 999.0, &[(11, 999.0)]);
    let mut join = LogicalJoin::new(
        base(&allocator, "Join", Some(schema_of(&[1]))),
        LogicalJoinType::Semi,
    );
    join.equal_conditions = vec![eq_condition(1, 11).into()];
    let mut join = LogicalPlan::Join(Box::new(join));
    join.set_children(vec![left, right]);

    let (stats, _) = derive(&mut join).expect("a semi join derives");
    assert!((stats.row_count() - 100.0 * SELECTION_FACTOR).abs() < f64::EPSILON);
    assert_eq!(
        stats.col_ndvs().get(&11),
        None,
        "the semi join keeps only the left side's columns"
    );
}

#[test]
fn a_projection_passes_the_count_through() {
    // `logical_projection.go` DeriveStats: row count unchanged, one NDV per
    // output expression.
    let allocator = PlanIdAllocator::new();
    let source = stated_source(&allocator, &[1, 2], 64.0, &[(1, 8.0), (2, 16.0)]);
    let mut projection = LogicalPlan::Projection(Box::new(LogicalProjection::new(
        base(&allocator, "Projection", Some(schema_of(&[1]))),
        vec![Expression::Column(column(1))],
    )));
    projection.set_children(vec![source]);

    let (stats, _) = derive(&mut projection).expect("a projection derives");
    assert!((stats.row_count() - 64.0).abs() < f64::EPSILON);
}

#[test]
fn depth_costs_no_host_stack() {
    // The driver rides `fold_owned`; a chain that would overflow a recursive
    // walk must derive. Sorts adopt the child profile, so the root's answer
    // is the source's, twenty thousand levels down (a plan's schema is read
    // through the sorts below it, so the cost grows with the square).
    let allocator = PlanIdAllocator::new();
    let mut plan = stated_source(&allocator, &[1], 42.0, &[(1, 7.0)]);
    for _ in 0..20_000 {
        let mut sort =
            LogicalPlan::Sort(Box::new(LogicalSort::new(base(&allocator, "Sort", None), Vec::new())));
        sort.set_children(vec![plan]);
        plan = sort;
    }

    let (stats, _) = derive(&mut plan).expect("depth alone must not fail");
    assert!((stats.row_count() - 42.0).abs() < f64::EPSILON);

    // Owned drop of a deep chain is itself recursive if left to `Drop`;
    // detach one level at a time so each drop is shallow.
    let mut cursor = plan;
    loop {
        let dummy = LogicalPlan::TableDual(Box::new(tidb_planner_core_operator_logicalop::table_dual::LogicalTableDual::default()));
        if cursor.children().is_empty() {
            break;
        }
        let child = cursor
            .set_child(0, dummy)
            .expect("child 0 exists while dismantling the chain");
        cursor = child;
    }
}

#[test]
fn a_source_without_table_stats_refuses_rather_than_guessing() {
    // Go's `initStats` always attaches at least the pseudo table before
    // DeriveStats runs; a bare source here means the builder skipped that,
    // and inventing 10000 rows for it would hide the gap.
    let allocator = PlanIdAllocator::new();
    let mut source = LogicalPlan::DataSource(Box::new(DataSource::new(
        base(&allocator, "DataSource", Some(schema_of(&[1]))),
        1,
        "t",
    )));

    let error = derive(&mut source).expect_err("a stat-less source refuses");
    assert!(format!("{error:?}").contains("table_stats"));
}

#[test]
fn a_pushed_equality_charges_gos_pseudo_rate() {
    // `deriveStatsByFilter` over an unanalyzed table takes
    // `pseudoSelectivity` (`selectivity.go:69`): one equality charges
    // `1/pseudoEqualRate = 1/1000`, so 10000 pseudo rows estimate 10 — the
    // number real TiDB prints for `a = 7` on an unanalyzed table.
    let allocator = PlanIdAllocator::new();
    let mut source = stated_source(&allocator, &[1], 10_000.0, &[(1, 8_000.0)]);
    let LogicalPlan::DataSource(op) = &mut source else {
        unreachable!()
    };
    op.columns = vec![tidb_model::GoShared::new({
            let info = tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            };
            info
        })].into();
    op.pushed_down_conds = vec![Expression::ScalarFunction(eq_condition_to_constant(1, 7).into())].into();
    attach_pseudo_collection(op);

    let (stats, _) = derive(&mut source).expect("an unanalyzed equality derives");
    assert!(
        (stats.row_count() - 10.0).abs() < f64::EPSILON,
        "10000 / pseudoEqualRate, got {}",
        stats.row_count()
    );
}

#[test]
fn two_pseudo_bounds_form_one_column_range() {
    // Go's pseudo table still owns one pseudo histogram per column, so
    // `Selectivity` merges these two predicates before estimating them.
    // A finite non-point range is `1/pseudoBetweenRate = 1/40`.
    let allocator = PlanIdAllocator::new();
    let mut source = stated_source(&allocator, &[1], 10_000.0, &[(1, 8_000.0)]);
    let LogicalPlan::DataSource(op) = &mut source else {
        unreachable!()
    };
    op.columns = vec![tidb_model::GoShared::new({
            let info = tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            };
            info
        })].into();
    op.pushed_down_conds = vec![
        Expression::ScalarFunction(comparison_condition_to_constant("ge", 1, 1).into()),
        Expression::ScalarFunction(comparison_condition_to_constant("le", 1, 3).into()),
    ].into();
    attach_pseudo_collection(op);

    let (stats, _) = derive(&mut source).expect("an unanalyzed bounded range derives");
    assert!(
        (stats.row_count() - 250.0).abs() < f64::EPSILON,
        "10000 / pseudoBetweenRate, got {}",
        stats.row_count()
    );
}

#[test]
fn no_conditions_still_answer_the_full_table() {
    // `Selectivity` with no conditions is 100% (`selectivity.go:61`).
    let allocator = PlanIdAllocator::new();
    let mut source = stated_source(&allocator, &[1], 500.0, &[(1, 5.0)]);
    let (stats, _) = derive(&mut source).expect("derives");
    assert!((stats.row_count() - 500.0).abs() < f64::EPSILON);
}

/// `col = const`, the shape `getConstantColumnID` resolves.
fn eq_condition_to_constant(col: i64, value: i64) -> ScalarFunction {
    comparison_condition_to_constant("eq", col, value)
}

fn comparison_condition_to_constant(name: &str, col: i64, value: i64) -> ScalarFunction {
    tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        name,
        FieldType::new(FieldTypeCode::Long),
        vec![
            Expression::Column(column(col)),
            Expression::Constant(tidb_expr::constant::Constant::new(
                tidb_datatype::Datum::new_int(value),
                FieldType::new(FieldTypeCode::Long),
            )),
        ],
    ).unwrap().into_scalar_function().unwrap()
}

#[test]
fn pseudo_column_range_quota_changes_statistics_cover() {
    // Go getMaskAndRanges drops the access mask after column-range fallback.
    // The uncovered bounds receive SelectionFactor once instead of 1/40.
    let allocator = PlanIdAllocator::new();
    for (quota, expected) in [(1, 8000.0), (0, 250.0)] {
        let mut source = stated_source(&allocator, &[1], 10_000.0, &[(1, 8_000.0)]);
        let LogicalPlan::DataSource(op) = &mut source else {
            unreachable!()
        };
        op.columns = vec![tidb_model::GoShared::new({
                let info = tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a"),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                };
                info
            })].into();
        op.pushed_down_conds = vec![
            Expression::ScalarFunction(comparison_condition_to_constant("ge", 1, 1).into()),
            Expression::ScalarFunction(comparison_condition_to_constant("le", 1, 3).into()),
        ].into();
        attach_pseudo_collection(op);
        let mut context = crate::rule::rule_tests::test_context(&allocator);
        context.range_max_size = quota;
        let (stats, _) = source
            .recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        assert_eq!(stats.row_count(), expected, "quota={quota}");
    }
}

#[test]
fn partial_dnf_index_range_preserves_logical_statistics_cover() {
    let allocator = PlanIdAllocator::new();
    let mut source = stated_source(&allocator, &[1, 2], 10_000.0, &[(1, 8000.0), (2, 8000.0)]);
    let LogicalPlan::DataSource(op) = &mut source else {
        unreachable!()
    };
    op.columns = ["a", "b"]
        .iter()
        .enumerate()
        .map(|(i, name)| tidb_model::GoShared::new({
                let info = tidb_model::ColumnInfo {
                    id: i as i64 + 1,
                    name: tidb_ast::CiString::new((*name).to_owned()),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                };
                info
            }))
        .collect();
    op.set_table_indices(vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
        id: 8,
        name: tidb_ast::CiString::new("ia"),
        state: tidb_model::SchemaState::PUBLIC,
        columns: vec![tidb_model::IndexColumn {
            name: tidb_ast::CiString::new("a"),
            offset: 0,
            length: -1,
            ..tidb_model::IndexColumn::default()
        }].into(),
        ..tidb_model::IndexInfo::default()
    })]);
    let branch = |value| {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "and",
            FieldType::new(FieldTypeCode::Long),
            vec![
                Expression::ScalarFunction(eq_condition_to_constant(1, value).into()),
                Expression::ScalarFunction(eq_condition(2, 1).into()),
            ],
        ).unwrap()
    };
    op.pushed_down_conds = vec![tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "or",
        FieldType::new(FieldTypeCode::Long),
        vec![branch(1), branch(3)],
    ).unwrap()].into();
    attach_pseudo_collection(op);
    for (factor, expected) in [(0.8, 16.0), (0.25, 5.0)] {
        let mut plan = source.clone();
        let mut context = crate::rule::rule_tests::test_context(&allocator);
        context.selectivity_factor = factor;
        let (stats, _) = plan
            .recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        assert!(
            (stats.row_count() - expected).abs() < 1e-12,
            "factor={factor}, rows={}",
            stats.row_count()
        );
    }
}

#[test]
fn deriving_a_data_source_fills_each_index_path_row_count_from_its_collection() {
    // Go `fillIndexPath` ends in `GetRowCountByIndexRanges` over the ranges
    // it just built: a pseudo table answers a point on a non-unique index
    // with `realtime / pseudoEqualRate` (10000 / 1000), whatever a caller
    // set before the derivation.
    let allocator = PlanIdAllocator::new();
    let mut source = stated_source(&allocator, &[1], 10_000.0, &[(1, 8_000.0)]);
    let LogicalPlan::DataSource(op) = &mut source else {
        unreachable!()
    };
    op.columns = vec![tidb_model::GoShared::new({
            let info = tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            };
            info
        })].into();
    op.set_table_indices(vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
        id: 8,
        name: tidb_ast::CiString::new("ia"),
        state: tidb_model::SchemaState::PUBLIC,
        columns: vec![tidb_model::IndexColumn {
            name: tidb_ast::CiString::new("a"),
            offset: 0,
            length: -1,
            ..tidb_model::IndexColumn::default()
        }].into(),
        ..tidb_model::IndexInfo::default()
    })]);
    op.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::index_path(op.table_indices()[0].clone()).into()];
    op.pushed_down_conds = vec![Expression::ScalarFunction(eq_condition_to_constant(1, 7).into())].into();
    op.all_possible_access_paths[0].row_estimate = Some(tidb_stats::default_row_est(1.0));
    attach_pseudo_collection(op);
    let context = crate::rule::rule_tests::test_context(&allocator);
    let (plan, result) =
        tidb_planner_core_operator_logicalop::rewrite::recursive_derive_stats_with_context(source, Vec::new(), &context);
    result.expect("derives");
    let LogicalPlan::DataSource(op) = plan else {
        unreachable!()
    };
    let estimate = op
        .path_by_index_id(8)
        .unwrap()
        .row_estimate
        .expect("the planner fills the index path's estimate");
    assert_eq!(estimate.est, 10.0);
}

#[test]
fn deriving_an_index_path_records_the_index_in_the_used_stats_ledger() {
    // Go `GetRowCountByIndexRanges` calls `recordUsedItemStatsStatus` for the
    // index before any estimate (`row_count_index.go:48`), with or without a
    // condition on it.
    #[derive(Default)]
    struct Recorder(std::cell::RefCell<Vec<(i64, i64, bool, bool)>>);
    impl tidb_planner_core_operator_logicalop::plan_context::UsedStatsRecorder for Recorder {
        fn record_used_info(&self, _physical_table_id: i64, _statistics: Option<&tidb_stats::Table>) {}

        fn record_used_item(
            &self,
            physical_table_id: i64,
            _table_name: &str,
            _statistics: Option<&tidb_stats::Table>,
            in_pseudo_table: bool,
            item_id: i64,
            is_index: bool,
        ) {
            self.0
                .borrow_mut()
                .push((physical_table_id, item_id, is_index, in_pseudo_table));
        }
    }
    let allocator = PlanIdAllocator::new();
    for conditions in [Vec::new(), vec![eq_condition_to_constant(1, 7)]] {
        let mut source = stated_source(&allocator, &[1], 10_000.0, &[(1, 8_000.0)]);
        let LogicalPlan::DataSource(op) = &mut source else {
            unreachable!()
        };
        op.columns = vec![tidb_model::GoShared::new({
                let info = tidb_model::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a"),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                };
                info
            })].into();
        op.set_table_indices(vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 8,
            name: tidb_ast::CiString::new("ia"),
            state: tidb_model::SchemaState::PUBLIC,
            columns: vec![tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("a"),
                offset: 0,
                length: -1,
                ..tidb_model::IndexColumn::default()
            }].into(),
            ..tidb_model::IndexInfo::default()
        })]);
        op.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::index_path(op.table_indices()[0].clone()).into()];
        op.pushed_down_conds = conditions
            .into_iter()
            .map(Expression::from)
            .collect();
        attach_pseudo_collection(op);
        let recorder = Recorder::default();
        let mut context = crate::rule::rule_tests::test_context(&allocator);
        context.used_stats_recorder = Some(&recorder);
        let (_, result) =
            tidb_planner_core_operator_logicalop::rewrite::recursive_derive_stats_with_context(source, Vec::new(), &context);
        result.expect("derives");
        let physical_id = recorder.0.borrow().first().map(|record| record.0);
        assert!(
            recorder
                .0
                .borrow()
                .iter()
                .any(|(_, item, is_index, in_pseudo)| (*item, *is_index, *in_pseudo)
                    == (8, true, true)),
            "index 8 is recorded, got {:?} for table {physical_id:?}",
            recorder.0.borrow()
        );
    }
}

/// Go master `TestDeriveStatsByFilterUsesMLogCommitTSSelectivity`
/// (`core/stats_mview_test.go`): with the active FAST refresh's window, the
/// mlog's commit-ts filters scale the source by their share of the retained
/// window instead of `Selectivity`.
#[test]
fn derive_stats_by_filter_uses_mlog_commit_ts_selectivity() {
    struct EstimationContext(tidb_exprctx::MLogCommitTSEstimation);
    impl tidb_exprctx::Columns for EstimationContext {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<tidb_datatype::Datum> {
            None
        }
        fn mlog_commit_ts_estimation(&self) -> Option<tidb_exprctx::MLogCommitTSEstimation> {
            Some(self.0)
        }
    }
    const fn compose_ts(physical: u64) -> u64 {
        physical << 18
    }
    let allocator = PlanIdAllocator::new();
    let mut commit_ts = Column::new(1, tidb_model::ColumnInfo::new_extra_commit_ts_col_info().field_type);
    commit_ts.id = tidb_model::column::EXTRA_COMMIT_TS_ID;
    let mut source = DataSource::new(base(&allocator, "DataSource", Some(Schema::new(vec![commit_ts.clone()]))), 100, "mlog");
    source.table_info = Some(tidb_model::GoShared::new(tidb_model::TableInfo {
        id: 100,
        name: CiString::new("mlog"),
        materialized_view_log: Some(tidb_model::GoShared::new(tidb_model::table::MaterializedViewLogInfo::default())),
        ..tidb_model::TableInfo::default()
    }));
    source.table_stats = Some(table_stats(100.0, &[]).into());
    let bound = |name: &str, tso: u64| {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            name,
            FieldType::new(FieldTypeCode::Tiny),
            vec![
                Expression::Column(commit_ts.clone()),
                Expression::Constant(tidb_expr::constant::Constant::new(
                    tidb_datatype::Datum::UInt(tso),
                    FieldType::new(FieldTypeCode::LongLong),
                )),
            ],
        )
        .unwrap()
    };
    source.pushed_down_conds = vec![bound("gt", compose_ts(20)), bound("le", compose_ts(50))].into();
    let mut plan = LogicalPlan::DataSource(Box::new(source));
    let estimation = EstimationContext(tidb_exprctx::MLogCommitTSEstimation {
        mlog_table_id: 100,
        retained_lower_tso: compose_ts(10),
        retained_upper_tso: compose_ts(110),
    });
    let mut context = crate::rule::rule_tests::test_context(&allocator);
    context.eval_context = &estimation;
    let (stats, _) = plan.recursive_derive_stats_with_context(&[], &context).unwrap();
    assert!((stats.row_count() - 30.0).abs() < 0.0001, "{}", stats.row_count());
}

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

//! `partidx`'s tests over the planner's `DataSource`.

use tidb_expr::testutil::new_function_with_mock_ctx;
use tidb_model::TableInfoHolder;
use tidb_ranger::points::StatementRangerEvaluator;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::constant::Constant;
use tidb_expr::column_resolver::NoResolver;

use tidb_planner_core_partidx::*;
use tidb_datatype::Datum;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_planner_util::path::AccessPath;
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, DataSource};
use tidb_planner_core_base::PlanIdAllocator;

fn integer_column(id: i64) -> Expression {
    Expression::Column(Column::new(id, FieldType::new(FieldTypeCode::LongLong)))
}

fn integer(value: i64) -> Expression {
    Expression::Constant(Constant::new(
        Datum::Int(value),
        FieldType::new(FieldTypeCode::LongLong),
    ))
}

fn compare(name: &str, left: Expression, right: Expression) -> Expression {
    new_function_with_mock_ctx(name, vec![left, right])
}

fn not_is_null(column: Expression) -> Expression {
    new_function_with_mock_ctx("not", vec![new_function_with_mock_ctx("isnull", vec![column])])
}

#[test]
fn exact_match_is_a_multiset_and_empty_constraints_always_match() {
    let a = compare("gt", integer_column(1), integer(0));
    let b = compare("lt", integer_column(1), integer(10));
    assert!(check_constraints(&StatementRangerEvaluator(&tidb_exprctx::NoColumns), true, &[], &[]));
    assert!(exact_match(&[a.clone(), b.clone()], &[b, a]));
    let duplicate = compare("eq", integer_column(1), integer(1));
    assert!(!exact_match(
        &[duplicate.clone(), duplicate.clone()],
        &[duplicate]
    ));
}

#[test]
fn comparison_and_not_null_implication_match_ranger_ranges() {
    let column = integer_column(1);
    let wider = compare("gt", column.clone(), integer(1));
    let narrower = compare("gt", column.clone(), integer(5));
    assert!(check_constraints(
        &StatementRangerEvaluator(&tidb_exprctx::NoColumns),
        true,
        std::slice::from_ref(&wider),
        std::slice::from_ref(&narrower)
    ));
    assert!(!check_constraints(&StatementRangerEvaluator(&tidb_exprctx::NoColumns), true, &[narrower], &[wider]));

    let pre = not_is_null(column.clone());
    assert!(check_constraints(
        &StatementRangerEvaluator(&tidb_exprctx::NoColumns),
        true,
        std::slice::from_ref(&pre),
        &[compare("ge", column.clone(), integer(0))]
    ));
    assert!(!check_constraints(
        &StatementRangerEvaluator(&tidb_exprctx::NoColumns),
        true,
        &[pre],
        &[new_function_with_mock_ctx("isnull", vec![column])]
    ));
}

#[test]
fn unsupported_predicates_only_match_exactly() {
    let pre = new_function_with_mock_ctx("sin", vec![integer_column(1)]);
    assert!(check_constraints(
        &StatementRangerEvaluator(&tidb_exprctx::NoColumns),
        true,
        std::slice::from_ref(&pre),
        std::slice::from_ref(&pre)
    ));
    assert!(!check_constraints(
        &StatementRangerEvaluator(&tidb_exprctx::NoColumns),
        true,
        &[pre],
        &[compare("gt", integer_column(1), integer(0))]
    ));
}

#[test]
fn plan_cache_not_null_proof_has_the_source_and_or_shape() {
    let target = integer_column(1);
    let other = integer_column(2);
    let pre = not_is_null(target.clone());
    let target_gt = compare("gt", target.clone(), integer(0));
    let other_gt = compare("gt", other.clone(), integer(0));

    assert!(always_meet_constraints(
        std::slice::from_ref(&pre),
        &[new_function_with_mock_ctx("and", vec![other_gt.clone(), target_gt.clone()])]
    ));
    assert!(!always_meet_constraints(
        std::slice::from_ref(&pre),
        &[new_function_with_mock_ctx("or", vec![other_gt, target_gt.clone()])]
    ));
    assert!(always_meet_constraints(
        std::slice::from_ref(&pre),
        &[new_function_with_mock_ctx(
            "or",
            vec![target_gt.clone(), compare("lt", integer(0), target.clone())]
        )]
    ));
    // `NOT (col IS NULL)` rejects a null inside the OR, that of another column
    // does not.
    for (column, met) in [(&target, true), (&other, false)] {
        assert_eq!(
            always_meet_constraints(
                std::slice::from_ref(&pre),
                &[new_function_with_mock_ctx("or", vec![not_is_null(column.clone()), target_gt.clone()])]
            ),
            met
        );
    }
    assert!(!always_meet_constraints(
        std::slice::from_ref(&pre),
        &[compare("nulleq", target.clone(), integer(0))]
    ));
    assert!(!always_meet_constraints(
        &[new_function_with_mock_ctx("isnull", vec![target.clone()])],
        &[target_gt]
    ));
    assert!(!always_meet_constraints(
        &[pre],
        &[new_function_with_mock_ctx("isnull", vec![target])]
    ));
}

#[test]
fn datasource_prunes_partial_paths_and_marks_the_ordinary_cached_plan() {
    let allocator = PlanIdAllocator::new();
    let column = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
    let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
    base.base
        .set_schema(Some(tidb_expr::schema::Schema::new(vec![column.clone()])));
    let mut source = DataSource::new(base, 1, "t");
    source.columns = vec![tidb_model::GoShared::new({
            let info = tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            };
            info
        })].into();
    source.set_table_indices(vec![
        tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 10,
            name: tidb_ast::CiString::new("partial"),
            condition_expr_string: "a > 0".to_owned(),
            ..tidb_model::IndexInfo::default()
        }),
        tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 20,
            name: tidb_ast::CiString::new("ordinary"),
            ..tidb_model::IndexInfo::default()
        }),
    ]);
    source.all_possible_access_paths = vec![
        AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
        tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone()).into(),
        tidb_planner_util::path::AccessPath::index_path(source.table_indices()[1].clone()).into(),
    ];
    source.pushed_down_conds = vec![compare("lt", integer_column(1), integer(0))].into();
    source.check_partial_indexes(&NoResolver, &StatementRangerEvaluator(&tidb_exprctx::NoColumns), false, true);
    assert_eq!(
        source.all_possible_access_paths,
        vec![
            AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
            tidb_planner_util::path::AccessPath::index_path(source.table_indices()[1].clone()).into(),
        ]
    );

    source
        .all_possible_access_paths
        .insert(1, tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone()).into());
    source.pushed_down_conds = vec![compare("gt", integer_column(1), integer(5))].into();
    source.path_by_index_id_mut(10).unwrap().forced = true;
    source.check_partial_indexes(&NoResolver, &StatementRangerEvaluator(&tidb_exprctx::NoColumns), true, true);
    assert_eq!(
        source.all_possible_access_paths,
        vec![tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone()).into()]
    );
    assert_eq!(
        source.path_by_index_id(10).unwrap().noncacheable_reason.as_deref(),
        Some("IndexScan of partial index is uncacheable")
    );
}


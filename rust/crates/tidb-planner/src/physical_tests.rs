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

//! Semantic tests for the physical plan tree. Written, not transcreated; see
//! the note in `tidb_planner_core_operator_logicalop::tests`.

use tidb_expr::testutil::new_function_with_mock_ctx;
use tidb_planner_core_base::PlanTree;
use crate::plan_cache_rebuild::RebuildPlanForCache;
use crate::post_optimize::{eliminate_physical_projection, eliminate_union_scan_and_lock, remove_union_scans};
use crate::resolve_indices::ResolveIndices;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_expr::column::Column;
use tidb_expr::constant::{Constant, ParamMarker};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;

use tidb_planner_core_operator_physicalop::*;
use tidb_planner_core_operator_physicalop::physical_hash_agg::get_hash_aggs;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_base::{BasePlan, JoinType, PlanIdAllocator};
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::{MppPartitionType, PhysicalProperty, TaskType};

fn scan(id: i32, columns: &[i64]) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "TableFullScan", 0);
    base.base.set_schema(Some(Schema::new(
        columns
            .iter()
            .map(|&unique_id| Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong)))
            .collect(),
    )));
    PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
        base,
        physical_table_id: i64::from(id),
        table_as_name: None,
        dynamic_partition_access: None,
        tbl_cols: std::sync::Arc::new(Vec::new()),
        store_type: Default::default(),
        keep_order: false,
        desc: false,
        ranges: tidb_ranger::types::Ranges::new().into(),
        ..Default::default()
    }))
}

fn selection(id: i32, child: PhysicalPlan) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "Selection", 0);
    base.set_children(vec![child]);
    PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
        base,
        ..PhysicalSelection::default()
    }))
}

fn hash_join(id: i32, left: PhysicalPlan, right: PhysicalPlan) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "HashJoin", 0);
    base.set_children(vec![left, right]);
    PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
        base,
        store_tp: Default::default(),
        mpp_shuffle_join: false,
        ..PhysicalHashJoin::default()
    }))
}

/// The values the templates are built under; each rebuild supplies its own.
fn build_parameters() -> [Datum; 4] {
    std::array::from_fn(|_| Datum::Int(0))
}

/// `isnull(column)`: a projection item that is neither a column nor a constant.
fn is_null_of(column: Column) -> Expression {
    new_function_with_mock_ctx("isnull", vec![Expression::Column(column)])
}

fn parameter_condition(name: &str, column: Column, order: i64) -> Expression {
    let mut parameter = Constant::new(Datum::Int(0), FieldType::new(FieldTypeCode::LongLong));
    parameter.param_marker = Some(ParamMarker { order });
    tidb_expr::new_function_base(
        &tidb_exprctx::PlanCacheParams(&build_parameters()),
        name,
        FieldType::new(FieldTypeCode::Tiny),
        vec![Expression::Column(column), Expression::Constant(parameter)],
    ).unwrap()
}

fn parameter_value(order: i64) -> Expression {
    let mut parameter = Constant::new(Datum::Int(0), FieldType::new(FieldTypeCode::LongLong));
    parameter.param_marker = Some(ParamMarker { order });
    Expression::Constant(parameter)
}

fn parameter_in_condition(column: Column, orders: &[i64]) -> Expression {
    let mut arguments = Vec::with_capacity(orders.len() + 1);
    arguments.push(Expression::Column(column));
    arguments.extend(orders.iter().copied().map(parameter_value));
    tidb_expr::new_function_base(
        &tidb_exprctx::PlanCacheParams(&build_parameters()),
        "in",
        FieldType::new(FieldTypeCode::Tiny),
        arguments,
    ).unwrap()
}

fn point_range(value: i64) -> tidb_ranger::types::Range {
    tidb_ranger::types::Range {
        low_val: tidb_ranger::types::RangeBound::one(Datum::Int(value)),
        high_val: tidb_ranger::types::RangeBound::one(Datum::Int(value)),
        collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::DEFAULT]),
        low_exclude: false,
        high_exclude: false,
    }
}

/// Gives a scan Go's `ts.Table` with an integer primary key handle (column
/// id 1) and marks its schema's column `unique_id` as that column, which
/// `buildRangeForTableScan` finds by `ColInfo2Col`.
fn with_int_handle_table(scan: &mut PhysicalTableScan, unique_id: i64) {
    let pk = tidb_model::ColumnInfo {
        id: 1,
        name: tidb_ast::CiString::new("a"),
        field_type: FieldType::new(FieldTypeCode::LongLong).with_added_flags(tidb_datatype::FieldTypeFlags::PRI_KEY),
        ..Default::default()
    };
    scan.table = Some(tidb_model::GoShared::new(tidb_model::TableInfo {
        pk_is_handle: true,
        columns: tidb_model::GoSharedPointerSlice::from_handles(vec![Some(tidb_model::GoShared::new(pk))]),
        ..Default::default()
    }));
    let mut schema = scan.base.base.schema().cloned().unwrap_or_default();
    for column in &mut schema.columns {
        if column.unique_id == unique_id {
            column.id = 1;
        }
    }
    scan.base.base.set_schema(Some(schema));
}

#[test]
fn cached_plan_rebuilds_normal_and_reader_scan_trees_without_mutating_template() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};

    let int_type = FieldType::new(FieldTypeCode::LongLong);
    let handle = Column::new(1, int_type.clone());
    let mut table_scan = scan(1, &[1]);
    let PhysicalPlan::TableScan(scan) = &mut table_scan else {
        unreachable!();
    };
    scan.ranges = vec![point_range(0)].into();
    with_int_handle_table(scan, 1);
    scan.access_condition = vec![
        parameter_condition("ge", handle.clone(), 0),
        parameter_condition("le", handle, 1),
    ].into();
    let table_reader = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: BasePhysicalPlan::with_id(2, "TableReader", 0),
        table_plan: Some(table_scan),
        ..PhysicalTableReader::default()
    }));

    let index_column = Column::new(2, int_type.clone());
    let mut index_scan = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
        data_source_schema: None,
        base: BasePhysicalPlan::with_id(3, "IndexRangeScan", 0),
        physical_table_id: 1,
        table_as_name: None,
        dynamic_partition_access: None,
        index_id: 2,
        index_name: "idx_v".into(),
        keep_order: false,
        desc: false,
        ranges: vec![point_range(0)].into(),
        ..Default::default()
    }));
    let PhysicalPlan::IndexScan(scan) = &mut index_scan else {
        unreachable!();
    };
    scan.access_condition = vec![parameter_condition("eq", index_column.clone(), 2)].into();
    scan.idx_cols = vec![index_column];
    scan.idx_col_lens = vec![tidb_datatype::UNSPECIFIED_LENGTH];
    let index_reader = PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexLookUpReader {
        base: BasePhysicalPlan::with_id(4, "IndexLookUp", 0),
        index_plan: Some(index_scan),
        ..PhysicalIndexLookUpReader::default()
    }));

    let template = hash_join(5, table_reader, index_reader);
    let rebuilt = template
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[
            Datum::Int(3),
            Datum::Int(7),
            Datum::Int(9),
        ]))
        .expect("every reader tier and its parameterized scan rebuilds");

    let PhysicalPlan::TableReader(original_reader) = &template.children()[0] else {
        panic!("table reader");
    };
    let Some(original_scan) = original_reader.table_plan.as_ref() else {
        panic!("table scan");
    };
    let PhysicalPlan::TableScan(original_scan) = original_scan else {
        panic!("table scan");
    };
    assert_eq!(original_scan.ranges[0].low_val, vec![Datum::Int(0)]);

    let PhysicalPlan::TableReader(rebuilt_reader) = &rebuilt.children()[0] else {
        panic!("table reader");
    };
    let PhysicalPlan::TableScan(rebuilt_scan) = rebuilt_reader
        .table_plan
        .as_ref()
        .expect("rebuilt table plan")
    else {
        panic!("table scan");
    };
    assert_eq!(rebuilt_scan.ranges[0].low_val, vec![Datum::Int(3)]);
    assert_eq!(rebuilt_scan.ranges[0].high_val, vec![Datum::Int(7)]);

    let PhysicalPlan::IndexLookUpReader(rebuilt_lookup) = &rebuilt.children()[1] else {
        panic!("index lookup reader");
    };
    let PhysicalPlan::IndexScan(rebuilt_index) = rebuilt_lookup
        .index_plan
        .as_ref()
        .expect("rebuilt index plan")
    else {
        panic!("index scan");
    };
    assert_eq!(rebuilt_index.ranges[0].low_val, vec![Datum::Int(9)]);
    assert_eq!(rebuilt_index.ranges[0].high_val, vec![Datum::Int(9)]);
    assert_eq!(rebuilt.id(), template.id(), "the operator shape is reused");
}

#[test]
fn cached_index_lookup_rebuilds_only_gos_index_plan() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};

    // No `ts.Table`: Go's buildRangeForTableScan would fail on it, so the
    // rebuild must not reach the table side.
    let invalid_table_side = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
        base: BasePhysicalPlan::with_id(901, "TableRowIDScan", 0),
        ..PhysicalTableScan::default()
    }));
    let lookup = PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexLookUpReader {
        base: BasePhysicalPlan::with_id(900, "IndexLookUp", 0),
        index_plan: None,
        table_plan: Some(invalid_table_side),
        ..PhysicalIndexLookUpReader::default()
    }));

    lookup
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[]))
        .expect("Go rebuilds IndexPlan only; TablePlan has no range to rebuild");
}

#[test]
fn physical_plan_cache_admission_matches_go_refusals() {
    use crate::plan_cache_rebuild::{is_plan_cacheable, PlanCacheabilityContext};

    let context = PlanCacheabilityContext {
        parameter_count: 1,
        enable_generated_columns: false,
        max_plan_size: 0,
    };
    let dual = PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
        base: BasePhysicalPlan::with_id(910, "TableDual", 0),
        row_count: 0,
    }));
    assert_eq!(
        is_plan_cacheable(&dual, context),
        Err("get a TableDual plan".to_owned())
    );

    let tiflash = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: BasePhysicalPlan::with_id(911, "TableReader", 0),
        store_type: tidb_kv::store_type::StoreType::TiFlash,
        ..PhysicalTableReader::default()
    }));
    assert_eq!(
        is_plan_cacheable(&tiflash, context),
        Err("TiFlash plan is un-cacheable".to_owned())
    );

    let full_scan = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
        base: BasePhysicalPlan::with_id(913, "IndexFullScan", 0),
        ..PhysicalIndexScan::default()
    }));
    let index_merge = PhysicalPlan::IndexMergeReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexMergeReader {
        base: BasePhysicalPlan::with_id(912, "IndexMerge", 0),
        partial_plans_raw: vec![full_scan],
        ..PhysicalIndexMergeReader::default()
    }));
    assert_eq!(
        is_plan_cacheable(&index_merge, context),
        Err("IndexMerge plan with full-scan is un-cacheable".to_owned())
    );
}

#[test]
fn physical_plan_cache_reads_noncacheable_reason_and_size() {
    use crate::plan_cache_rebuild::{is_plan_cacheable, PlanCacheabilityContext};

    let mut plan = selection(920, scan(921, &[1]));
    plan.base_mut()
        .base
        .set_noncacheable_reason("planner marked this shape unsafe");
    let unlimited = PlanCacheabilityContext {
        parameter_count: 0,
        enable_generated_columns: true,
        max_plan_size: 0,
    };
    assert_eq!(
        is_plan_cacheable(&plan, unlimited),
        Err("planner marked this shape unsafe".to_owned())
    );

    plan.base_mut().base = BasePlan::with_id(920, "Selection", 0);
    assert_eq!(
        is_plan_cacheable(
            &plan,
            PlanCacheabilityContext {
                max_plan_size: 1,
                ..unlimited
            }
        ),
        Err(
            "plan is too large(decided by the variable @@tidb_plan_cache_max_plan_size)".to_owned()
        )
    );
}

#[test]
fn cached_plan_rebuilds_the_same_tree_for_consecutive_parameter_sets() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};

    let int_type = FieldType::new(FieldTypeCode::LongLong);
    let handle = Column::new(1, int_type);
    let mut cached = scan(31, &[1]);
    let PhysicalPlan::TableScan(scan) = &mut cached else {
        unreachable!();
    };
    scan.ranges = vec![point_range(0)].into();
    with_int_handle_table(scan, 1);
    scan.access_condition = vec![parameter_condition("eq", handle, 0)].into();

    cached
        .rebuild_plan_for_cache_in_place(&CachedPlanRebuildContext::new(&[Datum::Int(3)]))
        .expect("the first cache hit rebuilds the retained tree");
    let PhysicalPlan::TableScan(scan) = &cached else {
        unreachable!();
    };
    assert_eq!(scan.ranges[0].low_val, vec![Datum::Int(3)]);

    cached
        .rebuild_plan_for_cache_in_place(&CachedPlanRebuildContext::new(&[Datum::Int(7)]))
        .expect("parameter markers survive for the next cache hit");
    let PhysicalPlan::TableScan(scan) = &cached else {
        unreachable!();
    };
    assert_eq!(scan.ranges[0].low_val, vec![Datum::Int(7)]);
}

#[test]
fn cached_plan_rebuilds_point_batch_index_merge_and_dml_owned_trees() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};
    use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild, TableRangeRebuild};

    let int_type = FieldType::new(FieldTypeCode::LongLong);
    let handle = Column::new(1, int_type.clone());
    let point = PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        lock: false,
        base: BasePhysicalPlan::with_id(11, "PointGet", 0),
        table_id: 1,
        tbl_info: None,
        partition: None,
        index_id: None,
        access_cols: None,
        ranges: vec![point_range(0)].into(),
        range_rebuild: Some(PointRangeRebuild::Table(TableRangeRebuild::int_handle(
            vec![parameter_condition("eq", handle, 0)],
            tidb_datatype::SharedFieldType::new(int_type.clone()),
            false,
        ))),
        select_lock: None,
        exec_memo: Default::default(),
    }));

    let index_column = Column::new(2, int_type);
    let batch = PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(BatchPointGetPlan {
        masking_exprs: None,
        exec_memo: Default::default(),
        base: BasePhysicalPlan::with_id(12, "BatchPointGet", 0),
        table_id: 1,
        index_id: Some(2),
        access_cols: None,
        unsigned_handle: false,
        ranges: vec![point_range(0), point_range(1)],
        partition_ids: None,
        partition_names: Vec::new(),
        range_rebuild: Some(PointRangeRebuild::Index(IndexRangeRebuild::new(
            vec![parameter_in_condition(index_column.clone(), &[1, 2])],
            vec![index_column],
            vec![tidb_datatype::UNSPECIFIED_LENGTH],
        ))),
        keep_order: false,
        desc: false,
        select_lock: None,
        lock: false,
}));
    let index_merge = PhysicalPlan::IndexMergeReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexMergeReader {
        base: BasePhysicalPlan::with_id(13, "IndexMerge", 0),
        partial_plans_raw: vec![point, batch],
        table_plan: None,
        ..PhysicalIndexMergeReader::default()
    }));
    let template = PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalDmlRoot {
        base: BasePhysicalPlan::with_id(14, "Update", 0),
        go_operator: "Update".to_owned(),
        select_plan: Some(index_merge),
        plan_id: 14,
        ..Default::default()
    }));

    let rebuilt = template
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[
            Datum::Int(5),
            Datum::Int(7),
            Datum::Int(9),
        ]))
        .expect("every owned point plan rebuilds through the DML root");
    let PhysicalPlan::Dml(dml) = rebuilt else {
        panic!("DML root");
    };
    let PhysicalPlan::IndexMergeReader(index_merge) = tidb_planner_core_operator_physicalop::PlanBox::into_inner(dml).select_plan.expect("select plan") else {
        panic!("index merge");
    };
    let PhysicalPlan::PointGet(point) = &index_merge.partial_plans_raw[0] else {
        panic!("point get");
    };
    assert_eq!(point.ranges[0].low_val, vec![Datum::Int(5)]);
    let PhysicalPlan::BatchPointGet(batch) = &index_merge.partial_plans_raw[1] else {
        panic!("batch point get");
    };
    assert_eq!(batch.ranges[0].low_val, vec![Datum::Int(7)]);
    assert_eq!(batch.ranges[1].low_val, vec![Datum::Int(9)]);
}

/// Go `buildRangesForPointGet` on a fast plan converts one constant per key
/// column (`IndexConstants`); the cached point plan takes that path when every
/// key column is pinned by one equality, in any condition order, for a
/// common handle and for a unique index alike.
#[test]
fn cached_point_plan_rebuilds_composite_equalities_as_one_closed_point() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};
    use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild, TableRangeRebuild};

    let int_type = FieldType::new(FieldTypeCode::LongLong);
    let first = Column::new(3, int_type.clone());
    let second = Column::new(4, int_type.clone());
    let template_range = tidb_ranger::types::Range {
        low_val: vec![Datum::Int(0), Datum::Int(0)].into(),
        high_val: vec![Datum::Int(0), Datum::Int(0)].into(),
        collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::DEFAULT, 2),
        low_exclude: false,
        high_exclude: false,
    };
    let lengths = vec![tidb_datatype::UNSPECIFIED_LENGTH; 2];
    // Conditions deliberately in reverse key order.
    let conditions = || {
        vec![
            parameter_condition("eq", second.clone(), 1),
            parameter_condition("eq", first.clone(), 0),
        ]
    };
    let common_handle = PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        lock: false,
        base: BasePhysicalPlan::with_id(31, "PointGet", 0),
        table_id: 1,
        tbl_info: None,
        partition: None,
        index_id: None,
        access_cols: None,
        ranges: vec![template_range.clone()],
        range_rebuild: Some(PointRangeRebuild::Table(TableRangeRebuild::common_handle(
            conditions(),
            vec![first.clone(), second.clone()],
            lengths.clone(),
        ))),
        select_lock: None,
        exec_memo: Default::default(),
    }));
    let unique_index = PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        lock: false,
        base: BasePhysicalPlan::with_id(32, "PointGet", 0),
        table_id: 1,
        tbl_info: None,
        partition: None,
        index_id: Some(5),
        access_cols: None,
        ranges: vec![template_range],
        range_rebuild: Some(PointRangeRebuild::Index(IndexRangeRebuild::new(
            conditions(),
            vec![first, second],
            lengths,
        ))),
        select_lock: None,
        exec_memo: Default::default(),
    }));

    for template in [common_handle, unique_index] {
        for parameters in [
            [Datum::Int(7), Datum::Int(-3)],
            [Datum::Int(9), Datum::Int(11)],
        ] {
            let rebuilt = template
                .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&parameters))
                .expect("two equalities rebuild one point");
            let PhysicalPlan::PointGet(point) = rebuilt else {
                panic!("point get");
            };
            assert_eq!(point.ranges.len(), 1);
            assert_eq!(point.ranges[0].low_val, parameters);
            assert_eq!(point.ranges[0].high_val, parameters);
            assert!(!point.ranges[0].low_exclude && !point.ranges[0].high_exclude);
            assert_eq!(point.ranges[0].collators.len(), 2);
        }
    }
}

/// The plan-cache detacher builds a string key's point as its collation sort
/// key under a binary-collated type (`convert_to_sort_key`; Go
/// `convertPointToSortKeyInPlace`, `points.go:128`). A rebuilt point range
/// carries exactly that shape -- the detacher is the one path that builds
/// it, as in Go's `buildRangeForIndexInfo`.
#[test]
fn cached_point_plan_rebuilds_a_collated_string_key_as_its_sort_key() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};
    use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild};

    let mut string_type = FieldType::new(FieldTypeCode::Varchar);
    string_type.set_flen(32);
    string_type.set_charset_name("utf8mb4");
    string_type.set_collation_name("utf8mb4_general_ci");
    let general_ci =
        tidb_charset::Collation::from_name("utf8mb4_general_ci").expect("a registered collation");
    let column = Column::new(3, string_type.clone());
    let mut parameter = Constant::new(
        Datum::String(tidb_datatype::StringDatum::new(Vec::new(), general_ci)),
        string_type.clone(),
    );
    parameter.param_marker = Some(ParamMarker { order: 0 });
    let mut eq = tidb_expr::new_function_base(
        &tidb_exprctx::PlanCacheParams(&[parameter.value.clone()]),
        "eq",
        FieldType::new(FieldTypeCode::Tiny),
        vec![
            Expression::Column(column.clone()),
            Expression::Constant(parameter),
        ],
    ).unwrap().into_scalar_function().unwrap();
    eq.collation
        .set_charset_and_collation("utf8mb4", "utf8mb4_general_ci");
    let template_range = tidb_ranger::types::Range {
        low_val: tidb_ranger::types::RangeBound::one(Datum::Bytes(Vec::new())),
        high_val: tidb_ranger::types::RangeBound::one(Datum::Bytes(Vec::new())),
        collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
        low_exclude: false,
        high_exclude: false,
    };
    let point = PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        lock: false,
        base: BasePhysicalPlan::with_id(34, "PointGet", 0),
        table_id: 1,
        tbl_info: None,
        partition: None,
        index_id: Some(5),
        access_cols: None,
        ranges: vec![template_range],
        range_rebuild: Some(PointRangeRebuild::Index(IndexRangeRebuild::new(
            vec![Expression::ScalarFunction(eq.into())],
            vec![column],
            vec![tidb_datatype::UNSPECIFIED_LENGTH],
        ))),
        select_lock: None,
        exec_memo: Default::default(),
    }));

    let value = Datum::String(tidb_datatype::StringDatum::new(
        b"Abc ".to_vec(),
        general_ci,
    ));
    let rebuilt = point
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[value]))
        .expect("one equality on a collated string key rebuilds one point");
    let PhysicalPlan::PointGet(point) = rebuilt else {
        panic!("point get");
    };
    let sort_key = tidb_datatype::get_collator("utf8mb4_general_ci").key(b"Abc ");
    assert_eq!(point.ranges.len(), 1);
    assert_eq!(
        point.ranges[0].low_val,
        vec![Datum::Bytes(sort_key.clone())],
        "the detacher's shape: the collation sort key, not the raw string"
    );
    assert_eq!(point.ranges[0].high_val, vec![Datum::Bytes(sort_key)]);
    assert_eq!(
        point.ranges[0].collators.as_slice(),
        [tidb_charset::Collation::Binary],
        "a sort-key point compares under the binary-collated key type"
    );
}

/// What `c_w_id = w_id AND w_id = ?` leaves over the parameters, `? = ?`, has
/// one value in every statement when both are integers: a rebuild needs no
/// statement for it. Over any other value, and for `NOW()`, it needs one.
#[test]
fn a_rebuild_compares_integer_parameters_without_a_statement() {
    use crate::plan_cache_rebuild::{rebuild_evaluate, CachedPlanRebuildContext};
    let deferred = |name: &str, arguments: Vec<Expression>| {
        let function = tidb_expr::new_function_base(
            &tidb_exprctx::PlanCacheParams(&build_parameters()),
            name,
            FieldType::new(FieldTypeCode::Tiny),
            arguments,
        )
        .unwrap();
        let mut constant = Constant::new(Datum::Int(0), FieldType::new(FieldTypeCode::Tiny));
        constant.deferred_expr = Some(Box::new(function));
        Expression::Constant(constant)
    };
    let evaluate = |expression: &Expression, values: &[Datum]| {
        let needs_statement = std::sync::atomic::AtomicBool::new(false);
        let value = rebuild_evaluate(expression, None, &CachedPlanRebuildContext::new(values), &needs_statement);
        assert_eq!(value.is_err(), needs_statement.into_inner());
        value.ok()
    };
    let comparison = |name| deferred(name, vec![parameter_value(0), parameter_value(1)]);
    for (name, answers) in [("eq", [1, 0]), ("ne", [0, 1]), ("lt", [0, 1]), ("ge", [1, 0])] {
        for (second, answer) in [(7, answers[0]), (8, answers[1])] {
            let value = evaluate(&comparison(name), &[Datum::Int(7), Datum::Int(second)]);
            assert_eq!(value, Some(Datum::Int(answer)), "7 {name} {second}");
        }
    }
    let text = Datum::String(tidb_datatype::StringDatum::new(b"7".to_vec(), tidb_charset::Collation::DEFAULT));
    assert_eq!(evaluate(&comparison("eq"), &[Datum::Int(7), text]), None);
    assert_eq!(evaluate(&deferred("plus", vec![parameter_value(0), parameter_value(1)]), &[Datum::Int(1), Datum::Int(2)]), None);
    assert_eq!(evaluate(&deferred("now", Vec::new()), &[]), None);
}

/// Go `buildRangesForBatchGet` on a fast batch plan (`IndexValueParams`):
/// the DNF the planner expands `(a, b) IN ((?, ?), (?, ?))` into rebuilds one
/// point per item, unioned in encoded key order like the detacher's DNF path.
#[test]
fn cached_batch_point_plan_rebuilds_dnf_equalities_as_unioned_points() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};
    use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild};

    let int_type = FieldType::new(FieldTypeCode::LongLong);
    let first = Column::new(3, int_type.clone());
    let second = Column::new(4, int_type);
    let conjunction = |orders: [i64; 2]| {
        new_function_with_mock_ctx("and", vec![
            parameter_condition("eq", first.clone(), orders[0]),
            parameter_condition("eq", second.clone(), orders[1]),
        ])
    };
    let dnf = new_function_with_mock_ctx("or", vec![conjunction([0, 1]), conjunction([2, 3])]);
    let template_range = tidb_ranger::types::Range {
        low_val: vec![Datum::Int(0), Datum::Int(0)].into(),
        high_val: vec![Datum::Int(0), Datum::Int(0)].into(),
        collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::DEFAULT, 2),
        low_exclude: false,
        high_exclude: false,
    };
    let batch = PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(BatchPointGetPlan {
        masking_exprs: None,
        exec_memo: Default::default(),
        base: BasePhysicalPlan::with_id(33, "BatchPointGet", 0),
        table_id: 1,
        index_id: Some(5),
        access_cols: None,
        unsigned_handle: false,
        ranges: vec![template_range.clone(), template_range],
        partition_ids: None,
        partition_names: Vec::new(),
        range_rebuild: Some(PointRangeRebuild::Index(IndexRangeRebuild::new(
            vec![dnf],
            vec![first, second],
            vec![tidb_datatype::UNSPECIFIED_LENGTH; 2],
        ))),
        keep_order: false,
        desc: false,
        select_lock: None,
        lock: false,
}));

    let rebuilt = batch
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[
            Datum::Int(9),
            Datum::Int(11),
            Datum::Int(7),
            Datum::Int(-3),
        ]))
        .expect("two tuples rebuild two points");
    let PhysicalPlan::BatchPointGet(batch) = rebuilt else {
        panic!("batch point get");
    };
    assert_eq!(batch.ranges.len(), 2);
    assert_eq!(batch.ranges[0].low_val, vec![Datum::Int(7), Datum::Int(-3)]);
    assert_eq!(
        batch.ranges[0].high_val,
        vec![Datum::Int(7), Datum::Int(-3)]
    );
    assert_eq!(batch.ranges[1].low_val, vec![Datum::Int(9), Datum::Int(11)]);
    assert!(batch
        .ranges
        .iter()
        .all(|range| !range.low_exclude && !range.high_exclude));
}

#[test]
/// Go `rebuildRange` over an index join: the join's mutable ranges are
/// rebuilt and `updateRange` hands them to the inner scan, whose own rebuild
/// (`buildRangeForIndexScan`) then re-detaches its empty `AccessCondition`
/// over `IdxCols` into a full range -- the join keeps the ranges it reads
/// (a Go testkit probe shows `[NULL,+inf]` on the inner scan after a hit).
fn cached_plan_rebuilds_index_join_range_and_updates_inner_reader() {
    use crate::plan_cache_rebuild::{CachedPlanRebuildContext};
    use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild};

    let index_column = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
    let inner_scan = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
        base: BasePhysicalPlan::with_id(21, "IndexRangeScan", 0),
        physical_table_id: 2,
        index_id: 3,
        index_name: "idx_probe".into(),
        ranges: vec![point_range(0)].into(),
        idx_cols: vec![index_column.clone()],
        idx_col_lens: vec![tidb_datatype::UNSPECIFIED_LENGTH],
        ..PhysicalIndexScan::default()
    }));
    let inner_reader = PhysicalPlan::IndexReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexReader {
        base: BasePhysicalPlan::with_id(22, "IndexReader", 0),
        index_plan: Some(inner_scan),
        output_columns: Vec::new(),
        ..Default::default()
    }));
    let mut base = BasePhysicalPlan::with_id(23, "IndexJoin", 0);
    base.set_children(vec![
        PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
            base: BasePhysicalPlan::with_id(20, "TableDual", 0),
            row_count: 1,
        })),
        inner_reader,
    ]);
    let template = PhysicalPlan::IndexJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexJoin {
        base,
        join_type: JoinType::Inner,
        inner_child_idx: 1,
        ranges: vec![point_range(0)].into(),
        range_rebuild: Some(PointRangeRebuild::Index(IndexRangeRebuild::new(
            vec![parameter_condition("eq", index_column.clone(), 0)],
            vec![index_column],
            vec![tidb_datatype::UNSPECIFIED_LENGTH],
        ))),
        ..PhysicalIndexJoin::default()
    }));

    let rebuilt = template
        .rebuild_plan_for_cache(&CachedPlanRebuildContext::new(&[Datum::Int(42)]))
        .expect("index-join mutable ranges rebuild and reach the inner scan");
    let PhysicalPlan::IndexJoin(rebuilt_join) = rebuilt else {
        panic!("index join");
    };
    assert_eq!(rebuilt_join.ranges[0].low_val, vec![Datum::Int(42)]);
    let PhysicalPlan::IndexReader(inner_reader) = &rebuilt_join.base.children()[1] else {
        panic!("inner index reader");
    };
    let PhysicalPlan::IndexScan(inner_scan) = inner_reader
        .index_plan
        .as_ref()
        .expect("inner reader plan")
    else {
        panic!("inner index scan");
    };
    assert_eq!(inner_scan.ranges, tidb_ranger::points::full_range());

    let PhysicalPlan::IndexJoin(template_join) = template else {
        unreachable!();
    };
    assert_eq!(template_join.ranges[0].low_val, vec![Datum::Int(0)]);
}

#[test]
fn tree_construction_and_base_accessors() {
    let tree = hash_join(3, selection(2, scan(1, &[1])), scan(4, &[2]));
    assert_eq!(tree.plan_count(), 4);
    assert_eq!(tree.tp(), "HashJoin");
    assert_eq!(tree.explain_id(false), "HashJoin_3");
    assert_eq!(tree.explain_id(true), "HashJoin");
    assert_eq!(tree.query_block_offset(), 0);

    let mut order = Vec::new();
    tree.walk_preorder(&mut |node| order.push(node.id()));
    assert_eq!(order, vec![3, 2, 1, 4]);
    tree.dismantle();
}

#[test]
fn set_child_replaces_and_returns_the_previous_node() {
    let mut tree = selection(2, scan(1, &[1]));
    let previous = tree.set_child(0, scan(9, &[7])).expect("child 0 exists");
    assert_eq!(previous.id(), 1);
    assert_eq!(tree.children()[0].id(), 9);
    tree.dismantle();
    previous.dismantle();
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn set_child_panics_on_an_out_of_range_index_like_go() {
    let mut tree = selection(2, scan(1, &[1]));
    let _ = tree.set_child(3, scan(10, &[8]));
}

#[test]
fn schema_falls_through_to_the_first_child() {
    let tree = selection(2, scan(1, &[11, 12]));
    let schema = tree.schema().expect("inherited from the scan");
    assert_eq!(schema.columns.len(), 2);

    let bare = PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
        base: BasePhysicalPlan::with_id(1, "TableDual", 0),
        row_count: 1,
    }));
    assert!(bare.schema().is_none());
    tree.dismantle();
}

#[test]
fn sequence_schema_uses_the_last_main_query_child_like_go() {
    let mut base = BasePhysicalPlan::with_id(3, "Sequence", 0);
    base.set_children(vec![scan(1, &[11]), scan(2, &[22, 23])]);
    let sequence = PhysicalPlan::Sequence(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSequence { base }));
    let schema = sequence.schema().expect("main query child schema");
    assert_eq!(
        schema
            .columns
            .iter()
            .map(|column| column.unique_id)
            .collect::<Vec<_>>(),
        vec![22, 23]
    );
    sequence.dismantle();
}

#[test]
fn childless_sequence_schema_uses_its_stamped_build_schema() {
    let mut base = BasePhysicalPlan::with_id(3, "Sequence", 0);
    base.base.set_schema(Some(Schema::new(vec![Column::new(
        31,
        FieldType::new(FieldTypeCode::LongLong),
    )])));
    let sequence = PhysicalPlan::Sequence(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSequence { base }));
    assert_eq!(
        sequence.schema().expect("stamped schema").columns[0].unique_id,
        31
    );
}

#[test]
fn stats_propagate_and_stats_count_reads_the_row_count() {
    let mut tree = selection(2, scan(1, &[1]));
    assert!(tree.stats_count().is_none());
    tree.set_stats(Some(StatsInfo::new(17.0, [(1_i64, 4.0)])));
    assert_eq!(tree.stats_count(), Some(17.0));
    tree.dismantle();
}

#[test]
fn child_req_props_round_trip() {
    let mut tree = hash_join(3, scan(1, &[1]), scan(2, &[2]));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { tree.child_req_prop(0) }))
            .is_err()
    );
    tree.base_mut()
        .set_children_req_props(vec![Some(PhysicalProperty::default()), None]);
    assert!(tree.child_req_prop(0).is_some());
    assert!(tree.child_req_prop(1).is_none());
    tree.base_mut()
        .set_xth_child_req_props(1, Some(PhysicalProperty::default()));
    assert!(tree.child_req_prop(1).is_some());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { tree.child_req_prop(7) }))
            .is_err()
    );
    tree.dismantle();
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn child_req_prop_setter_panics_on_an_out_of_range_index_like_go() {
    let mut tree = hash_join(3, scan(1, &[1]), scan(2, &[2]));
    tree.base_mut().set_xth_child_req_props(3, None);
}

#[test]
fn to_pb_refuses_exactly_as_the_go_base_body_does() {
    // Go's `PhysicalTableDual` has no `ToPB` of its own.
    let tree = PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
        base: BasePhysicalPlan::with_id(4, "TableDual", 0),
        ..PhysicalTableDual::default()
    }));
    let eval_ctx = tidb_exprctx::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
    let ctx = tidb_planner_core_operator_physicalop::to_pb::BuildPbContext {
        expr_ctx: &eval_ctx,
        tiflash_fast_scan: false,
        tiflash_fine_grained_shuffle_batch_size: 0,
        group_concat_max_len: 0,
        in_explain_stmt: false,
        use_dynamic_partition_prune: true,
    };
    let err = tree.to_pb(&ctx, StoreType::TiKv).expect_err("base body errors");
    assert_eq!(err.message(), "plan TableDual_4 fails converts to PB");
}

#[test]
fn join_accessors_answer_only_for_a_physical_join() {
    let tree = hash_join(3, scan(1, &[1]), scan(2, &[2]));
    assert_eq!(tree.get_join_type(), Some(JoinType::Inner));
    assert_eq!(tree.get_inner_child_idx(), Some(1));

    let scan_only = scan(5, &[1]);
    assert!(scan_only.get_join_type().is_none());
    assert!(scan_only.get_inner_child_idx().is_none());
    tree.dismantle();
}

#[test]
fn memory_usage_sums_the_whole_subtree() {
    let tree = selection(2, scan(1, &[1]));
    let PhysicalPlan::Selection(root) = &tree else {
        panic!("selection builds a Selection");
    };
    // Go `PhysicalSelection.MemoryUsage`: the physical base, one flag, and
    // every condition; the child is charged by its own walk.
    let own = root.base.go_memory_usage()
        + tidb_size::SIZE_OF_BOOL
        + root
            .conditions
            .iter()
            .map(tidb_expr::expression::Expression::memory_usage)
            .sum::<i64>();
    assert!(tree.memory_usage() > own);
    assert_eq!(
        tree.memory_usage(),
        own + tree.children()[0].memory_usage()
    );
    tree.dismantle();
}

#[test]
fn deep_chain_walks_and_tears_down_without_recursion() {
    const DEPTH: usize = 40_000;
    let mut node = scan(0, &[1]);
    for i in 1..DEPTH {
        node = selection(i as i32, node);
    }
    assert_eq!(node.plan_count(), DEPTH);
    assert_eq!(
        node.schema().expect("deep inherited schema").columns[0].unique_id,
        1
    );
    node.resolve_indices().expect("the base body cannot fail");

    let copy = node.deep_clone();
    assert_eq!(copy.plan_count(), DEPTH);
    copy.dismantle();
    node.dismantle();
}

#[test]
fn clone_shallow_keeps_the_node_and_drops_the_children() {
    let tree = hash_join(3, scan(1, &[1]), scan(2, &[2]));
    let shallow = tree.clone_shallow();
    assert_eq!(shallow.id(), 3);
    assert_eq!(shallow.get_join_type(), Some(JoinType::Inner));
    assert_eq!(shallow.children().len(), 0);
    assert_eq!(tree.children().len(), 2);
    tree.dismantle();
}

#[test]
fn resolve_indices_restores_tree_and_stops_after_first_child_error() {
    let mut left = selection(2, scan(1, &[1]));
    if let PhysicalPlan::Selection(op) = &mut left {
        op.conditions.push(Expression::Column(Column::new(
            99,
            FieldType::new(FieldTypeCode::LongLong),
        )));
    }
    let mut right = selection(4, scan(3, &[2]));
    if let PhysicalPlan::Selection(op) = &mut right {
        let mut column = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
        column.index = 77;
        op.conditions.push(Expression::Column(column));
    }
    let mut tree = hash_join(5, left, right);
    assert!(tree.resolve_indices().is_err());
    assert_eq!(tree.plan_count(), 5);
    assert_eq!(tree.children()[0].id(), 2);
    assert_eq!(tree.children()[1].id(), 4);
    let PhysicalPlan::Selection(right) = &tree.children()[1] else {
        panic!("right selection must be preserved");
    };
    let Expression::Column(column) = &right.conditions[0] else {
        panic!("right expression must be preserved");
    };
    assert_eq!(column.index, 77, "Go stops before binding the next sibling");
    tree.dismantle();
}

#[test]
fn table_scan_resolve_indices_binds_late_materialization_filter_condition() {
    // Go PhysicalTableScan.ResolveIndicesItself binds
    // LateMaterializationFilterCondition against the scan's pruned schema so
    // TiFlash receives 0-based scan column offsets rather than original table
    // schema offsets (which would fail with "Column index out of bound").
    let mut table_scan = scan(1, &[3, 4]);
    let PhysicalPlan::TableScan(op) = &mut table_scan else {
        panic!("expected PhysicalTableScan");
    };
    let mut filter_col = Column::new(3, FieldType::new(FieldTypeCode::LongLong));
    filter_col.index = 2; // original table column offset before pruning
    op.late_materialization_filter_condition
        .push(Expression::Column(filter_col));

    table_scan.resolve_indices().unwrap();

    let PhysicalPlan::TableScan(op) = &table_scan else {
        panic!("expected PhysicalTableScan");
    };
    let Expression::Column(resolved_col) = &op.late_materialization_filter_condition[0] else {
        panic!("expected column expression");
    };
    assert_eq!(
        resolved_col.index, 0,
        "late_materialization_filter_condition column must resolve to pruned scan schema offset 0"
    );
    table_scan.dismantle();
}

#[test]
fn index_merge_resolve_indices_binds_virtual_columns_with_and_without_table_plan() {
    // Go PhysicalIndexMergeReader.ResolveIndices binds the table plan's
    // virtual expressions (or the reader's for an index-only merge) against
    // the reader output, before visiting either kind of hidden plan.
    for has_table_plan in [false, true] {
        let mut dependency = Column::new(11, FieldType::new(FieldTypeCode::LongLong));
        dependency.index = 77;
        let mut generated = Column::new(12, FieldType::new(FieldTypeCode::LongLong));
        generated.virtual_expr = Some(Box::new(Expression::Column(dependency.clone())));
        let mut base = BasePhysicalPlan::with_id(3, "IndexMerge", 0);
        base.base.set_schema(Some(Schema::new(vec![
            generated.clone(),
            dependency.clone(),
        ])));
        let table_plan = has_table_plan.then(|| {
            let mut table = scan(1, &[11, 12]);
            table
                .base_mut()
                .base
                .set_schema(Some(Schema::new(vec![dependency, generated])));
            table
        });
        let mut reader = PhysicalPlan::IndexMergeReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexMergeReader {
            base,
            table_plan,
            partial_plans_raw: vec![scan(2, &[11])],
            ..Default::default()
        }));
        reader.resolve_indices().unwrap();
        let PhysicalPlan::IndexMergeReader(reader) = &reader else {
            unreachable!();
        };
        let source = reader.table_plan.as_ref().map_or_else(
            || reader.base.base.schema().unwrap(),
            |plan| plan.schema().unwrap(),
        );
        let generated = source
            .columns
            .iter()
            .find(|col| col.unique_id == 12)
            .unwrap();
        let Expression::Column(dependency) = generated.virtual_expr.as_deref().unwrap() else {
            panic!("generated expression must remain a column");
        };
        assert_eq!(dependency.index, 1, "must use the reader output position");
    }
}

#[test]
fn index_merge_resolve_indices_stops_before_partial_plans_on_table_error() {
    let mut table = selection(2, scan(1, &[11]));
    if let PhysicalPlan::Selection(op) = &mut table {
        op.conditions.push(Expression::Column(Column::new(
            99,
            FieldType::new(FieldTypeCode::LongLong),
        )));
    }
    let mut partial = scan(3, &[11]);
    let mut schema = partial.schema().unwrap().clone();
    schema.columns[0].index = 77;
    partial.base_mut().base.set_schema(Some(schema));
    let mut base = BasePhysicalPlan::with_id(4, "IndexMerge", 0);
    base.base.set_schema_shared(table.schema_shared().cloned());
    let mut reader = PhysicalPlan::IndexMergeReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexMergeReader {
        base,
        table_plan: Some(table),
        partial_plans_raw: vec![partial],
        ..Default::default()
    }));
    assert!(reader.resolve_indices().is_err());
    let PhysicalPlan::IndexMergeReader(reader) = &reader else {
        unreachable!();
    };
    assert_eq!(
        reader.partial_plans_raw[0].schema().unwrap().columns[0].index,
        77
    );
}

#[test]
fn flatten_list_push_down_plan_reverses_a_unary_chain() {
    let reader_base = BasePhysicalPlan::with_id(4, "TableReader", 0);
    let reader = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: reader_base,
        ..PhysicalTableReader::default()
    }));
    let mut projection_base = BasePhysicalPlan::with_id(3, "Projection", 0);
    projection_base.set_children(vec![reader]);
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: projection_base,
        ..PhysicalProjection::default()
    }));
    let selection = selection(2, projection);
    let mut limit_base = BasePhysicalPlan::with_id(1, "Limit", 0);
    limit_base.set_children(vec![selection]);
    let limit = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLimit {
        base: limit_base,
        ..PhysicalLimit::default()
    }));

    let flattened = flatten_list_push_down_plan(&limit);
    assert_eq!(
        flattened.iter().map(|plan| plan.tp()).collect::<Vec<_>>(),
        ["TableReader", "Projection", "Selection", "Limit"]
    );
}

#[test]
fn flatten_tree_push_down_plan_records_non_adjacent_parents() {
    fn local(id: i32, left: PhysicalPlan, right: PhysicalPlan) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "LocalIndexLookUp", 0);
        base.set_children(vec![left, right]);
        PhysicalPlan::LocalIndexLookUp(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLocalIndexLookUp {
            base,
            index_handle_offsets: Vec::new(),
        }))
    }

    let index_scan_1 = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
        base: BasePhysicalPlan::with_id(1, "IndexScan", 0),
        ..PhysicalIndexScan::default()
    }));
    let mut projection_base = BasePhysicalPlan::with_id(2, "Projection", 0);
    projection_base.set_children(vec![index_scan_1]);
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: projection_base,
        ..PhysicalProjection::default()
    }));
    let mut limit_2_base = BasePhysicalPlan::with_id(3, "Limit", 0);
    limit_2_base.set_children(vec![projection]);
    let limit_2 = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLimit {
        base: limit_2_base,
        ..PhysicalLimit::default()
    }));
    let index_scan_2 = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
        base: BasePhysicalPlan::with_id(4, "IndexScan", 0),
        ..PhysicalIndexScan::default()
    }));
    let table_scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
        base: BasePhysicalPlan::with_id(5, "TableScan", 0),
        ..PhysicalTableScan::default()
    }));
    let lookup_2 = local(6, index_scan_2, table_scan);
    let lookup_1 = local(7, limit_2, lookup_2);
    let mut limit_1_base = BasePhysicalPlan::with_id(8, "Limit", 0);
    limit_1_base.set_children(vec![lookup_1]);
    let limit_1 = PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLimit {
        base: limit_1_base,
        ..PhysicalLimit::default()
    }));

    let (flattened, parents) = flatten_tree_push_down_plan(&limit_1);
    assert_eq!(
        flattened.iter().map(|plan| plan.tp()).collect::<Vec<_>>(),
        [
            "IndexFullScan",
            "Projection",
            "Limit",
            "IndexFullScan",
            "TableFullScan",
            "LocalIndexLookUp",
            "LocalIndexLookUp",
            "Limit"
        ]
    );
    assert_eq!(parents, std::collections::BTreeMap::from([(2, 6), (3, 5)]));
}

#[test]
fn max_one_row_enumeration_needs_an_orderless_root_property() {
    // `ExhaustPhysicalPlans4LogicalMaxOneRow`: a required order or a
    // TiFlash (MPP) property enumerates nothing; the admitted arm builds
    // exactly one PhysicalMaxOneRow whose child property caps ExpectedCnt
    // at 2 — one row to keep, one to prove the violation.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalMaxOneRow};
    use tidb_planner_property::SortItem;
    use tidb_planner_property::stats_info::StatsInfo;
    use tidb_planner_property::task_type::TaskType;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalMaxOneRow::TYPE, 7);
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    let logical = LogicalMaxOneRow::new(base);

    let ordered = PhysicalProperty {
        sort_items: vec![SortItem::from_unique_id(3, false)],
        ..PhysicalProperty::default()
    };
    assert!(
        exhaust_physical_plans_4_logical_max_one_row(&logical, &ordered, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator)).is_empty()
    );

    let mpp = PhysicalProperty {
        task_tp: TaskType::Mpp,
        ..PhysicalProperty::default()
    };
    assert!(exhaust_physical_plans_4_logical_max_one_row(&logical, &mpp, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator)).is_empty());

    let plans = exhaust_physical_plans_4_logical_max_one_row(&logical, &PhysicalProperty::default(), &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans.len(), 1);
    let PhysicalPlan::MaxOneRow(mor) = &plans[0] else {
        panic!("a PhysicalMaxOneRow, got {:?}", plans[0]);
    };
    assert_eq!(mor.base.base.query_block_offset(), 7);
    assert!((mor.base.base.stats_info().expect("stats").row_count() - 1.0).abs() < f64::EPSILON);
    let child_prop = mor.base.child_req_prop(0).expect("the child property");
    assert!((child_prop.expected_cnt - 2.0).abs() < f64::EPSILON);
    assert_eq!(child_prop.task_tp, TaskType::Root);
    assert!(child_prop.sort_items.is_empty());
}

#[test]
fn max_one_row_and_hash_agg_preserve_the_no_cop_requirement() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalAggregation, LogicalMaxOneRow};
    use tidb_planner_property::CteProducerStatus;

    let allocator = PlanIdAllocator::new();
    let required = PhysicalProperty {
        cte_producer_status: CteProducerStatus::AllCteCanMpp,
        no_cop_push_down: true,
        ..PhysicalProperty::default()
    };

    let max = LogicalMaxOneRow::new(BaseLogicalPlan::new(&allocator, LogicalMaxOneRow::TYPE, 0));
    let plans = exhaust_physical_plans_4_logical_max_one_row(&max, &required, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    let PhysicalPlan::MaxOneRow(max) = &plans[0] else {
        panic!("a PhysicalMaxOneRow, got {:?}", plans[0]);
    };
    let child = max.base.child_req_prop(0).expect("max child property");
    assert_eq!(child.cte_producer_status, CteProducerStatus::AllCteCanMpp);
    assert!(child.no_cop_push_down);

    let aggregation = LogicalAggregation::new(
        BaseLogicalPlan::new(&allocator, LogicalAggregation::TYPE, 0),
        Vec::new(),
        Vec::new(),
    );
    let plans = get_hash_aggs(&aggregation, &required, 0, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans.len(), 1, "NoCopPushDown admits only root HashAgg");
    let PhysicalPlan::HashAgg(hash) = &plans[0] else {
        panic!("a PhysicalHashAgg, got {:?}", plans[0]);
    };
    let child = hash.base.child_req_prop(0).expect("hash child property");
    assert_eq!(child.task_tp, TaskType::Root);
    assert!(child.no_cop_push_down);
}

#[test]
fn mpp_hash_agg_enumeration_matches_go_run_modes() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalAggregation};
    use tidb_planner_core_operator_physicalop::{AggMppRunMode, PhysicalPlan};
    use tidb_planner_property::stats_info::StatsInfo;
    use tidb_expression_aggregation::{names, AggFuncDesc};
    use tidb_exprctx::ZonedNoColumns;
    use tidb_datatype::SessionTimeZone;

    let allocator = PlanIdAllocator::new();
    let input = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
    let value = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
    let count = AggFuncDesc::new(
        &ZonedNoColumns(SessionTimeZone::utc()),
        names::COUNT,
        vec![Expression::Column(value)],
        false,
    )
    .expect("count descriptor");
    let mut base = BaseLogicalPlan::new(&allocator, LogicalAggregation::TYPE, 0);
    base.base.set_stats(Some(StatsInfo::new(100.0, [])));
    base.base.set_schema(Some(Schema::new(vec![Column::new(
        3,
        FieldType::new(FieldTypeCode::LongLong),
    )])));
    base.set_has_tiflash(true);
    let aggregation =
        LogicalAggregation::new(base, vec![count], vec![Expression::Column(input.clone())]);
    let root = PhysicalProperty::default();
    let plans = get_hash_aggs(&aggregation, &root, 0, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) });
    for (store, admits_mpp) in [("tikv", true), ("tiflash", false)] {
        let blacklists = tidb_sessionctx::pushdown_blacklists::PushdownBlacklists::default();
        blacklists.publish_expressions(std::collections::HashMap::from([(
            "count".into(), tidb_expr::infer_pushdown::blacklist_store_mask(store),
        )]));
        let sctx = tidb_sessionctx::StmtContext::for_query().refresh_pushdown_blacklists(&blacklists);
        let candidates = get_hash_aggs(&aggregation, &root, 0, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&sctx, &allocator) });
        assert_eq!(candidates.iter().any(|candidate| matches!(candidate,
            PhysicalPlan::HashAgg(agg) if agg.mpp_run_mode != AggMppRunMode::NoMpp
        )), admits_mpp, "MPP enumeration must use the {store} blacklist mask");
    }
    let modes: Vec<AggMppRunMode> = plans
        .iter()
        .filter_map(|plan| match plan {
            PhysicalPlan::HashAgg(agg) if agg.mpp_run_mode != AggMppRunMode::NoMpp => {
                Some(agg.mpp_run_mode)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        modes,
        [
            AggMppRunMode::Mpp1Phase,
            AggMppRunMode::Mpp2Phase,
            AggMppRunMode::MppTiDB,
        ]
    );
    let one_phase = plans
        .iter()
        .find_map(|plan| match plan {
            PhysicalPlan::HashAgg(agg) if agg.mpp_run_mode == AggMppRunMode::Mpp1Phase => {
                Some(agg.base.child_req_prop(0).expect("MPP child property"))
            }
            _ => None,
        })
        .expect("one-phase candidate");
    assert_eq!(one_phase.mpp_partition_tp, MppPartitionType::Hash);
    assert_eq!(
        one_phase.mpp_partition_cols[0].col.unique_id,
        input.unique_id
    );
}

#[test]
fn a_table_dual_is_born_inside_its_own_root_task() {
    // `findBestTask4LogicalTableDual` (`physical_table_dual.go:79`): a
    // 0/1-row dual satisfies any order vacuously, so only a required order
    // over MORE than one row answers the invalid task; the built plan
    // carries the logical dual's stats, offset, schema, names and RowCount.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalTableDual};
    use tidb_planner_property::SortItem;
    use tidb_planner_property::stats_info::StatsInfo;
    use tidb_datatype::FieldName;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, 3);
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    base.base.set_schema(Some(Schema::default()));
    base.base.set_output_names(vec![FieldName::default()]);
    let mut dual = LogicalTableDual::new(base, 1);

    let sorted = PhysicalProperty {
        sort_items: vec![SortItem::from_unique_id(3, false)],
        ..PhysicalProperty::default()
    };
    // One row: the order is vacuous, the task is real.
    let task = find_best_task_4_logical_table_dual(&dual, &sorted, &allocator);
    assert!(!task.invalid(), "a 1-row dual satisfies any order");

    // More than one row under a required order: Go's invalid task.
    dual.row_count = 2;
    let task = find_best_task_4_logical_table_dual(&dual, &sorted, &allocator);
    assert!(task.invalid());

    // The unordered build carries everything across.
    dual.row_count = 1;
    let task = find_best_task_4_logical_table_dual(&dual, &PhysicalProperty::default(), &allocator);
    let Some(PhysicalPlan::TableDual(built)) = task.plan() else {
        panic!("a PhysicalTableDual, got {:?}", task.plan());
    };
    assert_eq!(built.row_count, 1);
    assert_eq!(built.explain_info(), "rows:1");
    assert_eq!(built.base.base.query_block_offset(), 3);
    assert!(built.base.base.schema().is_some());
    assert_eq!(built.base.base.output_names().len(), 1);
    assert!((built.base.base.stats_info().expect("stats").row_count() - 1.0).abs() < f64::EPSILON);
}

#[test]
fn a_cte_table_promises_no_order_and_is_born_in_a_root_task() {
    // `findBestTask4LogicalCTETable` (`physical_cte_table.go:56`): ANY
    // required sort answers the invalid task (unlike the dual there is no
    // 1-row escape); the built plan carries stats, schema, IDForStorage and
    // Go's fixed query-block offset 0, and explains as `Scan on CTE_N`.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalCTETable};
    use tidb_planner_property::SortItem;
    use tidb_planner_property::stats_info::StatsInfo;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalCTETable::TYPE, 5);
    base.base.set_stats(Some(StatsInfo::new(4.0, [])));
    base.base.set_schema(Some(Schema::default()));
    let cte = LogicalCTETable {
        base,
        seed_stat: None,
        name: "cte0".to_owned(),
        id_for_storage: 7,
        seed_schema: None,
    };

    let sorted = PhysicalProperty {
        sort_items: vec![SortItem::from_unique_id(1, false)],
        ..PhysicalProperty::default()
    };
    assert!(find_best_task_4_logical_cte_table(&cte, &sorted, &allocator).invalid());

    let task = find_best_task_4_logical_cte_table(&cte, &PhysicalProperty::default(), &allocator);
    let Some(PhysicalPlan::CTETable(built)) = task.plan() else {
        panic!("a PhysicalCTETable, got {:?}", task.plan());
    };
    assert_eq!(built.id_for_storage, 7);
    assert_eq!(built.explain_info(), "Scan on CTE_7");
    assert_eq!(
        built.base.base.query_block_offset(),
        0,
        "Go inits at offset 0"
    );
    assert!(built.base.base.schema().is_some());
    assert!((built.base.base.stats_info().expect("stats").row_count() - 4.0).abs() < f64::EPSILON);
}

#[test]
fn a_show_and_its_ddl_jobs_twin_are_born_in_root_tasks() {
    // `findBestTask4LogicalShow{,DDLJobs}` (`physical_show.go:75,91`): any
    // required sort answers the invalid task; the built plans carry the
    // logical contents/extractor/JobNumber and schema over Go's fixed
    // one-row pseudo stats at query-block offset 0.
    use tidb_planner_core_operator_logicalop::{
        BaseLogicalPlan, LogicalShow, LogicalShowDDLJobs, ShowContents,
        ShowStatsMetaPredicateExtractor,
    };
    use tidb_planner_property::SortItem;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalShow::TYPE, 0);
    base.base.set_schema(Some(Schema::default()));
    let mut show = LogicalShow::new(base, ShowContents::default());
    show.extractor = Some(Box::new(
        ShowStatsMetaPredicateExtractor::default(),
    ));

    let sorted = PhysicalProperty {
        sort_items: vec![SortItem::from_unique_id(1, false)],
        ..PhysicalProperty::default()
    };
    assert!(find_best_task_4_logical_show(&show, &sorted, &allocator).invalid());

    let task = find_best_task_4_logical_show(&show, &PhysicalProperty::default(), &allocator);
    let Some(PhysicalPlan::Show(built)) = task.plan() else {
        panic!("a PhysicalShow, got {:?}", task.plan());
    };
    assert!(built.extractor.is_some(), "the extractor rides across");
    assert!(built.base.base.schema().is_some());
    assert!(
        (built.base.base.stats_info().expect("stats").row_count() - 1.0).abs() < f64::EPSILON,
        "Go's one-row pseudo stats"
    );

    let mut base = BaseLogicalPlan::new(&allocator, LogicalShowDDLJobs::TYPE, 0);
    base.base.set_schema(Some(Schema::default()));
    let jobs = LogicalShowDDLJobs::new(base, 30);
    assert!(find_best_task_4_logical_show_ddl_jobs(&jobs, &sorted, &allocator).invalid());
    let task =
        find_best_task_4_logical_show_ddl_jobs(&jobs, &PhysicalProperty::default(), &allocator);
    let Some(PhysicalPlan::ShowDDLJobs(built)) = task.plan() else {
        panic!("a PhysicalShowDDLJobs, got {:?}", task.plan());
    };
    assert_eq!(built.job_number, 30);
    assert_eq!(built.base.base.query_block_offset(), 0);
}

#[test]
fn root_leaf_tasks_reject_an_index_join_runtime_property() {
    use tidb_planner_core_operator_logicalop::{
        BaseLogicalPlan, LogicalCTETable, LogicalShow, LogicalShowDDLJobs, LogicalTableDual,
        ShowContents,
    };
    use tidb_planner_property::IndexJoinRuntimeProp;

    let allocator = PlanIdAllocator::new();
    let prop = PhysicalProperty {
        index_join_prop: Some(std::sync::Arc::new(IndexJoinRuntimeProp {
            other_conditions: Vec::new(),
            outer_join_keys: Vec::new(),
            inner_join_keys: Vec::new(),
            avg_inner_row_count: 1.0,
            table_range_scan: true,
        })),
        ..PhysicalProperty::default()
    };

    let dual = LogicalTableDual::new(
        BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, 0),
        1,
    );
    assert!(find_best_task_4_logical_table_dual(&dual, &prop, &allocator).invalid());

    let cte = LogicalCTETable {
        base: BaseLogicalPlan::new(&allocator, LogicalCTETable::TYPE, 0),
        seed_stat: None,
        name: "cte0".to_owned(),
        id_for_storage: 1,
        seed_schema: None,
    };
    assert!(find_best_task_4_logical_cte_table(&cte, &prop, &allocator).invalid());

    let show = LogicalShow::new(
        BaseLogicalPlan::new(&allocator, LogicalShow::TYPE, 0),
        ShowContents::default(),
    );
    assert!(find_best_task_4_logical_show(&show, &prop, &allocator).invalid());

    let jobs = LogicalShowDDLJobs::new(
        BaseLogicalPlan::new(&allocator, LogicalShowDDLJobs::TYPE, 0),
        10,
    );
    assert!(find_best_task_4_logical_show_ddl_jobs(&jobs, &prop, &allocator).invalid());
}

#[test]
fn a_selection_enumerates_one_root_candidate_with_scaled_stats() {
    // `ExhaustPhysicalPlans4LogicalSelection` (`physical_selection.go:54`):
    // one root-side candidate; stats scale to the parent's expected count
    // (ScaleByExpectCnt) and the child property drops CanAddEnforcer
    // (CloneEssentialFields does not copy it).
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalSelection};
    use tidb_planner_property::stats_info::StatsInfo;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 2);
    base.base.set_stats(Some(StatsInfo::new(100.0, [])));
    let selection = LogicalSelection::new(base, Vec::new());

    let prop = PhysicalProperty {
        expected_cnt: 10.0,
        can_add_enforcer: true,
        ..PhysicalProperty::default()
    };
    let plans = exhaust_physical_plans_4_logical_selection(&selection, &prop, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans.len(), 1);
    let PhysicalPlan::Selection(built) = &plans[0] else {
        panic!("a Selection, got {:?}", plans[0]);
    };
    assert!(
        (built.base.base.stats_info().expect("stats").row_count() - 10.0).abs() < f64::EPSILON,
        "scaled 100 -> 10"
    );
    let child_prop = built.base.child_req_prop(0).expect("child prop");
    assert!(
        !child_prop.can_add_enforcer,
        "CloneEssentialFields drops CanAddEnforcer"
    );
    assert!((child_prop.expected_cnt - 10.0).abs() < f64::EPSILON);
}

#[test]
fn selection_and_projection_emit_tiflash_candidates_when_mpp_is_allowed() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalProjection, LogicalSelection};
    use tidb_planner_property::stats_info::StatsInfo;

    let allocator = PlanIdAllocator::new();
    let mut selection_base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
    selection_base
        .base
        .set_stats(Some(StatsInfo::new(10.0, [])));
    selection_base.set_has_tiflash(true);
    let selection = LogicalSelection::new(selection_base, Vec::new());
    let selection_plans = exhaust_physical_plans_4_logical_selection(&selection, &PhysicalProperty::default(), &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) });
    assert_eq!(selection_plans.len(), 2);
    assert_eq!(
        selection_plans[1]
            .base()
            .child_req_prop(0)
            .expect("MPP child property")
            .task_tp,
        TaskType::Mpp
    );

    let mut projection_base = BaseLogicalPlan::new(&allocator, LogicalProjection::TYPE, 0);
    projection_base
        .base
        .set_stats(Some(StatsInfo::new(10.0, [])));
    projection_base.set_has_tiflash(true);
    let projection = LogicalProjection::new(projection_base, Vec::new());
    let projection_plans = exhaust_physical_plans_4_logical_projection(&projection, &PhysicalProperty::default(), &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) });
    assert_eq!(projection_plans.len(), 2);
    assert_eq!(
        projection_plans[1]
            .base()
            .child_req_prop(0)
            .expect("MPP child property")
            .task_tp,
        TaskType::Mpp
    );
}

#[test]
fn published_blacklist_prevents_remote_candidate_enumeration() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalProjection, LogicalSelection};
    let allocator = PlanIdAllocator::new();
    let col = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
    let expression = new_function_with_mock_ctx("gt", vec![Expression::Column(col.clone()), Expression::Column(col)]);
    let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
    base.set_has_tiflash(true);
    let selection = LogicalSelection::new(base, vec![expression.clone()]);
    let mut base = BaseLogicalPlan::new(&allocator, LogicalProjection::TYPE, 0);
    base.set_has_tiflash(true);
    let projection = LogicalProjection::new(base, vec![expression]);
    let prop = PhysicalProperty::default();
    for (store, expected_mpp) in [("tikv", true), ("tiflash", false)] {
        let blacklists = tidb_sessionctx::pushdown_blacklists::PushdownBlacklists::default();
        blacklists.publish_expressions(std::collections::HashMap::from([(
            "gt".into(),
            tidb_expr::infer_pushdown::blacklist_store_mask(store),
        )]));
        let sctx = tidb_sessionctx::StmtContext::for_query().refresh_pushdown_blacklists(&blacklists);
        let selections = exhaust_physical_plans_4_logical_selection(&selection, &prop, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&sctx, &allocator) });
        let projections = exhaust_physical_plans_4_logical_projection(&projection, &prop, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&sctx, &allocator) });
        for candidates in [selections, projections] {
            assert_eq!(
                candidates
                    .iter()
                    .any(|p| p.base().child_req_prop(0).unwrap().task_tp == TaskType::Mpp),
                expected_mpp,
                "candidate admission must consult the {store} policy before allocating plans"
            );
        }
    }
}

#[test]
fn a_projection_maps_the_order_or_refuses_and_drops_constant_items() {
    // `TryToGetChildProp` + `tryTransformSortItems`
    // (`logical_projection.go:524,553`): a bare column maps through, a
    // scalar function refuses the enumeration, and Go's switch silently
    // DROPS an item projected from a Constant — a quirk reproduced, not
    // fixed.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalProjection};
    use tidb_datatype::Datum;
    use tidb_expr::column::Column;
    use tidb_expr::expression::{Constant, Expression};
    use tidb_expr::schema::Schema;

    let allocator = PlanIdAllocator::new();
    let out = |id| {
        Column::new(
            id,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        )
    };
    let mut schema = Schema::default();
    schema.columns = vec![out(101), out(102), out(103)];
    let mut base = BaseLogicalPlan::new(&allocator, LogicalProjection::TYPE, 0);
    base.base.set_schema(Some(schema));
    let exprs = vec![
        Expression::Column(out(1)),
        Expression::Constant(Constant::new(
            Datum::Null,
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        )),
        is_null_of(out(1)),
    ];
    let projection = LogicalProjection::new(base, exprs);

    // Column item 101 maps to child column 1; constant item 102 is DROPPED.
    let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[101, 102]), false, f64::MAX, false);
    let child = projection
        .try_to_get_child_prop(&prop)
        .expect("column+constant order crosses");
    assert_eq!(child.sort_items.len(), 1, "the constant item vanished");
    assert_eq!(child.sort_items[0].col.unique_id, 1);

    // A scalar-function item refuses the enumeration entirely.
    let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[103]), false, f64::MAX, false);
    assert!(
        exhaust_physical_plans_4_logical_projection(&projection, &prop, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator))
            .is_empty()
    );
}

#[test]
fn partial_order_projection_maps_columns_and_rejects_computed_keys() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalProjection};
    use tidb_planner_property::{PartialOrderInfo, SortItem};

    let allocator = PlanIdAllocator::new();
    let ty = FieldType::new(FieldTypeCode::LongLong);
    let output = Column::new(101, ty.clone());
    let input = Column::new(1, ty.clone());
    let mut base = BaseLogicalPlan::new(&allocator, LogicalProjection::TYPE, 0);
    base.base
        .set_schema(Some(Schema::new(vec![output.clone()])));
    let mut projection = LogicalProjection::new(base, vec![Expression::Column(input.clone())]);
    let prop = PhysicalProperty {
        task_tp: TaskType::CopMultiRead,
        partial_order_info: Some(PartialOrderInfo {
            sort_items: vec![SortItem::new(output, true)],
        }),
        ..PhysicalProperty::default()
    };
    let child = projection.try_to_get_child_prop(&prop).unwrap();
    let order = child.partial_order_info.unwrap();
    assert_eq!(order.sort_items, vec![SortItem::new(input, true)]);
    assert_eq!(
        prop.partial_order_info.as_ref().unwrap().sort_items[0]
            .col
            .unique_id,
        101
    );

    projection.exprs[0] = is_null_of(Column::new(1, ty.clone()));
    assert!(projection.try_to_get_child_prop(&prop).is_none());
    projection.exprs[0] = Expression::Constant(Constant::new(Datum::Null, ty));
    assert!(projection
        .try_to_get_child_prop(&prop)
        .unwrap()
        .partial_order_info
        .unwrap()
        .sort_items
        .is_empty());
}

#[test]
fn a_physical_sort_retains_scalar_by_items_like_go() {
    // Go `getPhysicalSort` copies `LogicalSort.ByItems` verbatim, and
    // `getNominalSort` keeps them too while asking the child for the column
    // a `+`/`-` chain follows.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalSort};
    use tidb_expression_aggregation::ByItems;

    let allocator = PlanIdAllocator::new();
    let field_type = FieldType::new(FieldTypeCode::LongLong);
    let column = Column::new(1, field_type.clone());
    let expression = tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "plus",
        field_type,
        vec![
            Expression::Column(column),
            Expression::Constant(Constant::new(
                Datum::Int(1),
                FieldType::new(FieldTypeCode::LongLong),
            )),
        ],
    ).unwrap();
    let base = BaseLogicalPlan::new(&allocator, LogicalSort::TYPE, 0);
    let sort = LogicalSort::new(base, vec![ByItems::new(expression.clone(), true)]);

    let plans =
        exhaust_physical_plans_4_logical_sort(&sort, &PhysicalProperty::default(), &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    // Go `GetPropByOrderByItemsContainScalarFunc`: `col + 1` follows `col`'s
    // order, so beside the PhysicalSort there is a non-column NominalSort
    // asking the child for `col` descending; both keep the full ByItems.
    assert_eq!(plans.len(), 2, "a PhysicalSort and a NominalSort");
    let PhysicalPlan::Sort(physical) = &plans[0] else {
        panic!("a PhysicalSort, got {:?}", plans[0]);
    };
    assert!(physical.by_items[0].expr.equal(&expression));
    assert!(physical.by_items[0].desc);
    let PhysicalPlan::NominalSort(nominal) = &plans[1] else {
        panic!("a NominalSort, got {:?}", plans[1]);
    };
    assert!(!nominal.only_column);
    assert!(nominal.by_items[0].expr.equal(&expression));
    let child = nominal.base.child_req_prop(0).expect("a required child property");
    assert_eq!(child.sort_items.len(), 1);
    assert!(child.sort_items[0].desc);
}

#[test]
fn a_limit_enumerates_the_three_task_types_in_order() {
    // `ExhaustPhysicalPlans4LogicalLimit` (`physical_limit.go:53`): no
    // required order admitted; one candidate per task type in Go's fixed
    // order, each child property capped at Count + Offset.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalLimit};

    let allocator = PlanIdAllocator::new();
    let base = BaseLogicalPlan::new(&allocator, LogicalLimit::TYPE, 0);
    let limit = LogicalLimit::new(base, 5, 20);

    let sorted = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[1]), false, f64::MAX, false);
    assert!(exhaust_physical_plans_4_logical_limit(&limit, &sorted, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) }).is_empty());

    let required = PhysicalProperty {
        cte_producer_status: tidb_planner_property::CteProducerStatus::AllCteCanMpp,
        no_cop_push_down: true,
        ..PhysicalProperty::default()
    };
    let plans = exhaust_physical_plans_4_logical_limit(&limit, &required, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) });
    assert_eq!(plans.len(), 3);
    let expected = [
        TaskType::CopSingleRead,
        TaskType::CopMultiRead,
        TaskType::Root,
    ];
    for (plan, tp) in plans.iter().zip(expected) {
        let PhysicalPlan::Limit(built) = plan else {
            panic!("a Limit, got {plan:?}");
        };
        assert_eq!(built.offset, 5);
        assert_eq!(built.count, 20);
        let child = built.base.child_req_prop(0).expect("child prop");
        assert_eq!(child.task_tp, tp);
        assert_eq!(
            child.cte_producer_status,
            tidb_planner_property::CteProducerStatus::AllCteCanMpp
        );
        assert!(child.no_cop_push_down);
        assert!(
            (child.expected_cnt - 25.0).abs() < f64::EPSILON,
            "Count + Offset"
        );
    }
}

#[test]
fn a_lock_enumerates_one_candidate_and_explains_go_style() {
    // `ExhaustPhysicalPlans4LogicalLock` (`physical_lock.go:44`) + the
    // `{LockType} {WaitSec}` ExplainInfo — Go prints WaitSec even for lock
    // types that carry none.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalLock, SelectLockType};
    use tidb_planner_property::stats_info::StatsInfo;

    let allocator = PlanIdAllocator::new();
    let mut base = BaseLogicalPlan::new(&allocator, LogicalLock::TYPE, 0);
    base.base.set_stats(Some(StatsInfo::new(50.0, [])));
    let lock = LogicalLock::new(base, tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type: SelectLockType::ForUpdate, wait_sec: 3, ..Default::default() });

    let mut mpp = PhysicalProperty::default();
    mpp.task_tp = TaskType::Mpp;
    assert!(exhaust_physical_plans_4_logical_lock(&lock, &mpp, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator)).is_empty());

    let plans =
        exhaust_physical_plans_4_logical_lock(&lock, &PhysicalProperty::default(), &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans.len(), 1);
    let PhysicalPlan::Lock(built) = &plans[0] else {
        panic!("a Lock, got {:?}", plans[0]);
    };
    assert_eq!(built.explain_info(), "for update 3");
    assert_eq!(
        built.base.base.query_block_offset(),
        0,
        "Go inits at offset 0"
    );
}

#[test]
fn a_union_all_fans_one_child_property_per_child() {
    // `ExhaustPhysicalPlans4LogicalUnionAll` (`physical_union_all.go:77`):
    // no order promised; one candidate with one per-child property carrying
    // the parent's expected count. The partition form re-stamps the type.
    use tidb_planner_core_operator_logicalop::{
        BaseLogicalPlan, LogicalPartitionUnionAll, LogicalPlan, LogicalTableDual, LogicalUnionAll,
    };

    let allocator = PlanIdAllocator::new();
    let child = |offset| {
        LogicalPlan::TableDual(Box::new(LogicalTableDual::new(
            BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, offset),
            1,
        )))
    };
    let mut base = BaseLogicalPlan::new(&allocator, LogicalUnionAll::TYPE, 0);
    base.set_children(vec![child(0), child(0)]);
    let union = LogicalUnionAll::new(base);

    let sorted = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[1]), false, f64::MAX, false);
    assert!(
        exhaust_physical_plans_4_logical_union_all(&union, &sorted, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator)).is_empty()
    );

    let prop = PhysicalProperty {
        expected_cnt: 7.0,
        cte_producer_status: tidb_planner_property::CteProducerStatus::AllCteCanMpp,
        no_cop_push_down: true,
        ..PhysicalProperty::default()
    };
    let plans = exhaust_physical_plans_4_logical_union_all(&union, &prop, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans.len(), 1);
    let PhysicalPlan::UnionAll(built) = &plans[0] else {
        panic!("a UnionAll, got {:?}", plans[0]);
    };
    assert!(!built.mpp);
    assert!(built.base.child_req_prop(0).is_some() && built.base.child_req_prop(1).is_some());
    assert!((built.base.child_req_prop(1).expect("prop").expected_cnt - 7.0).abs() < f64::EPSILON);
    for child_idx in 0..2 {
        let child = built.base.child_req_prop(child_idx).expect("child prop");
        assert_eq!(
            child.cte_producer_status,
            tidb_planner_property::CteProducerStatus::AllCteCanMpp
        );
        assert!(child.no_cop_push_down);
    }

    let partition = LogicalPartitionUnionAll { union_all: union };
    let plans =
        exhaust_physical_plans_4_logical_partition_union_all(&partition, &prop, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator));
    assert_eq!(plans[0].base().base.tp(), "PartitionUnion", "re-stamped");
}

#[test]
fn a_sequence_plans_producers_at_root_and_stamps_some_cte_failed_mpp() {
    // `ExhaustPhysicalPlans4LogicalSequence` (`physical_sequence.go:95`),
    // non-MPP arm: every producer child gets `{Root, MaxFloat64,
    // SomeCTEFailedMpp}`, the LAST child gets the parent's essential
    // property with SomeCTEFailedMpp stamped on, and the sequence's schema
    // is the last child's.
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan, LogicalSequence, LogicalTableDual};
    use tidb_planner_property::CteProducerStatus;

    let allocator = PlanIdAllocator::new();
    let child = || {
        LogicalPlan::TableDual(Box::new(LogicalTableDual::new(
            BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, 0),
            1,
        )))
    };
    let mut base = BaseLogicalPlan::new(&allocator, LogicalSequence::TYPE, 0);
    base.set_children(vec![child(), child(), child()]);
    let sequence = LogicalSequence::new(base);

    let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[9]), false, 100.0, false);
    // MPP is allowed, but the required order keeps the all-MPP choice out
    // (`prop.IsSortItemEmpty()`).
    let plans = exhaust_physical_plans_4_logical_sequence(&sequence, &prop, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) });
    assert_eq!(plans.len(), 1);
    let PhysicalPlan::Sequence(built) = &plans[0] else {
        panic!("a Sequence, got {:?}", plans[0]);
    };
    for producer_idx in 0..2 {
        let producer = built.base.child_req_prop(producer_idx).expect("prop");
        assert_eq!(producer.task_tp, TaskType::Root);
        assert!((producer.expected_cnt - f64::MAX).abs() < f64::EPSILON);
        assert_eq!(
            producer.cte_producer_status,
            CteProducerStatus::SomeCteFailedMpp
        );
        assert!(producer.sort_items.is_empty());
    }
    let main = built.base.child_req_prop(2).expect("prop");
    assert_eq!(
        main.sort_items, prop.sort_items,
        "the main query keeps the order"
    );
    assert!((main.expected_cnt - 100.0).abs() < f64::EPSILON);
    assert_eq!(
        main.cte_producer_status,
        CteProducerStatus::SomeCteFailedMpp
    );
    assert_eq!(PhysicalSequence::explain_info(), "Sequence Node");
}

#[test]
fn an_apply_copies_all_its_own_fields() {
    // `physical_apply.go`'s Clone: the embedded hash join plus
    // CanUseCache/Concurrency/KeepOrder/OuterSchema/NoDecorrelate all ride
    // the copy.
    use tidb_expr::expression::CorrelatedColumn;

    let apply = PhysicalPlan::Apply(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalApply {
        hash_join: PhysicalHashJoin::default(),
        can_use_cache: true,
        concurrency: 4,
        keep_order: true,
        outer_schema: vec![CorrelatedColumn::default()],
        no_decorrelate: true,
    }));
    let copied = apply.clone_shallow();
    let PhysicalPlan::Apply(copy) = &copied else {
        panic!("an Apply, got {copied:?}");
    };
    assert!(copy.can_use_cache);
    assert_eq!(copy.concurrency, 4);
    assert!(copy.keep_order);
    assert_eq!(copy.outer_schema.len(), 1);
    assert!(copy.no_decorrelate);
}

#[test]
fn physical_correlated_rebind_reaches_readers_and_shares_one_outer_cell() {
    // Go `coreusage.ExtractCorColumnsBySchema4PhysicalPlan`: reader plans are
    // traversed and every occurrence of one outer column receives the same
    // `*types.Datum` that Apply writes through its returned OuterSchema.
    use std::sync::Arc;
    use tidb_expr::expression::CorrelatedColumn;

    let field_type = FieldType::new(FieldTypeCode::LongLong);
    let outer_column = Column::new(42, field_type.clone());
    let mut inner_selection = selection(1202, scan(1201, &[7]));
    let PhysicalPlan::Selection(selection) = &mut inner_selection else {
        unreachable!();
    };
    selection.conditions = vec![
        Expression::CorrelatedColumn(CorrelatedColumn::new(outer_column.clone())),
        Expression::CorrelatedColumn(CorrelatedColumn::new(outer_column.clone())),
    ].into();
    let mut inner = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: BasePhysicalPlan::with_id(1203, "TableReader", 0),
        table_plan: Some(inner_selection),
        ..PhysicalTableReader::default()
    }));

    let outer_schema = Schema::new(vec![outer_column]);
    let rebound = extract_cor_columns_by_schema_4_physical_plan(&mut inner, &outer_schema);
    assert_eq!(rebound.len(), 1);
    assert_eq!(rebound[0].column.index, 0);
    rebound[0].bind(Datum::Int(17));

    let extracted = extract_correlated_cols_4_physical_plan(&inner);
    assert_eq!(extracted.len(), 2);
    assert!(extracted
        .iter()
        .all(|column| column.eval() == Datum::Int(17)));
    let shared = rebound[0].data.as_ref().expect("outer binding");
    assert!(extracted
        .iter()
        .all(|column| Arc::ptr_eq(shared, column.data.as_ref().expect("inner binding"))));
}

// ***************************************************************************
// Child/schema access boundaries in physical schema assembly and post-opt.
// ***************************************************************************

#[test]
fn a_childless_physical_join_panics_when_building_its_schema_like_go() {
    let join = PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
        base: BasePhysicalPlan::with_id(1, "HashJoin", 0),
        store_tp: Default::default(),
        mpp_shuffle_join: false,
        ..PhysicalHashJoin::default()
    }));
    // Go `BuildPhysicalJoinSchema` indexes `join.Children()[0]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        build_physical_join_schema(JoinType::Inner, &join)
    }))
    .is_err());
}

#[test]
fn a_single_child_physical_join_panics_on_the_missing_right_child_like_go() {
    let join = PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
        base: BasePhysicalPlan::with_id(1, "HashJoin", 0),
        store_tp: Default::default(),
        mpp_shuffle_join: false,
        ..PhysicalHashJoin::default()
    }));
    let mut join = join;
    join.base_mut().set_children(vec![scan(1, &[11])]);
    // Go indexes `join.Children()[1]` in the merge arm.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        build_physical_join_schema(JoinType::Inner, &join)
    }))
    .is_err());
}

#[test]
fn a_childless_projection_panics_when_post_eliminating_like_go() {
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: BasePhysicalPlan::with_id(2, "Projection", 0),
        ..PhysicalProjection::default()
    }));
    // Go `canProjectionBeEliminatedStrict` indexes `p.Children()[0]`.
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        eliminate_physical_projection(projection, &std::collections::BTreeSet::new())
    }))
    .is_err());
}

/// Go `PhysicalHashJoin.MemoryUsage` (`physical_hash_join.go:354-368`)
/// charges the join's own keys and conditions over the plan base, and the
/// subtree walk still adds each child once.
#[test]
fn join_memory_usage_charges_its_own_keys_and_conditions() {
    let tree = hash_join(3, scan(1, &[1]), scan(2, &[2]));
    let PhysicalPlan::HashJoin(join) = &tree else {
        panic!("hash_join builds a HashJoin");
    };
    let own = join.memory_usage();
    assert!(own > join.base.go_schema_producer_memory_usage());
    let mut heavier = join.clone();
    heavier.is_null_eq.push(false);
    assert_eq!(heavier.memory_usage(), own + tidb_size::SIZE_OF_BOOL);
    assert_eq!(
        tree.memory_usage(),
        own + tree
            .children()
            .iter()
            .map(|child| child.memory_usage())
            .sum::<i64>()
    );
    tree.dismantle();
}

/// Go `ColWithCmpFuncManager.MemoryUsage` (`physical_index_join.go:335-358`)
/// charges Go's empty manager, the target column, the op names, the args,
/// and what `AppendNewExpr` allocates per op: a type-only `TmpConstant`, and
/// one compare func plus one `AffectedColSchema` entry per DISTINCT column
/// the args reference. Two ops over the same column share that column.
#[test]
fn index_join_compare_filters_weigh_what_gos_manager_allocates() {
    use tidb_expr::memory_usage::GO_EMPTY_SCHEMA_SIZE;
    use tidb_size::{SIZE_OF_FUNC, SIZE_OF_POINTER};
    let long = || tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Long);
    let target_col = tidb_expr::column::Column::new(1, long());
    let outer = tidb_expr::column::Column::new(2, long());
    let filters = ColWithCmpFuncManager {
        target_col: target_col.clone(),
        target_index_offset: 0,
        col_length: tidb_datatype::UNSPECIFIED_LENGTH,
        ops: vec!["gt", "le"],
        args: vec![
            tidb_expr::expression::Expression::Column(outer.clone()),
            tidb_expr::expression::Expression::Column(outer.clone()),
        ],
    };
    let mut tmp_constant = tidb_expr::constant::Constant::default();
    tmp_constant.ret_type = Some(tidb_datatype::SharedFieldType::new(long()));
    let expected = GO_EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE
        + SIZE_OF_FUNC
        + target_col.memory_usage()
        + (GO_EMPTY_SCHEMA_SIZE + SIZE_OF_POINTER + outer.memory_usage())
        + ("gt".len() + "le".len()) as i64
        + 2 * outer.memory_usage()
        + 2 * tmp_constant.memory_usage();
    assert_eq!(filters.memory_usage(), expected);
}

#[test]
fn shuffle_resolves_partition_keys_against_source_not_worker_output() {
    let source = scan(100, &[1, 2]);
    let key = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
    let mut projection_base = BasePhysicalPlan::with_id(101, "Projection", 0);
    projection_base
        .base
        .set_schema(Some(Schema::new(vec![key.clone()])));
    projection_base.set_children(vec![source]);
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: projection_base,
        exprs: vec![Expression::Column(key.clone())],
        ..Default::default()
    }));
    let mut base = BasePhysicalPlan::with_id(102, "Shuffle", 0);
    base.set_children(vec![projection]);
    let mut plan = PhysicalPlan::Shuffle(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalShuffle {
        base,
        concurrency: 2,
        tails: vec![101],
        data_sources: vec![100],
        by_item_arrays: vec![vec![Expression::Column(key)]],
        ..Default::default()
    }));
    plan.resolve_indices().unwrap();
    let PhysicalPlan::Shuffle(shuffle) = &plan else {
        unreachable!()
    };
    let Expression::Column(key) = &shuffle.by_item_arrays[0][0] else {
        unreachable!()
    };
    assert_eq!(key.index, 1);
    assert_eq!(plan.schema().unwrap().len(), 1);
    assert_eq!(
        shuffle.explain_info(false).unwrap(),
        "execution info: concurrency:2, data sources:[TableFullScan_100]"
    );
    let cloned = plan.deep_clone();
    let PhysicalPlan::Shuffle(cloned) = cloned else {
        unreachable!()
    };
    assert_eq!(
        cloned.referenced_plan(100).unwrap().schema().unwrap().len(),
        2
    );
    assert!(cloned.referenced_plan(999).is_err());
    assert_eq!(
        crate::plan_cache_rebuild::is_plan_cacheable(
            &plan,
            crate::plan_cache_rebuild::PlanCacheabilityContext {
                parameter_count: 0,
                enable_generated_columns: false,
                max_plan_size: 0
            }
        ),
        Err("get a Shuffle plan".to_owned())
    );
}

#[test]
fn shuffle_keeps_source_projection_alive_across_post_optimization() {
    let source = scan(100, &[1, 2]);
    let schema = source.schema().unwrap().clone();
    let mut base = BasePhysicalPlan::with_id(101, "Projection", 0);
    base.base.set_schema(Some(schema.clone()));
    base.set_children(vec![source]);
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base,
        exprs: schema
            .columns
            .iter()
            .cloned()
            .map(Expression::Column)
            .collect(),
        ..Default::default()
    }));
    let mut base = BasePhysicalPlan::with_id(102, "Sort", 0);
    base.set_children(vec![projection]);
    let sort = PhysicalPlan::Sort(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSort {
        base,
        ..Default::default()
    }));
    let mut base = BasePhysicalPlan::with_id(103, "Shuffle", 0);
    base.set_children(vec![sort]);
    let plan = PhysicalPlan::Shuffle(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalShuffle {
        base,
        concurrency: 2,
        tails: vec![102],
        data_sources: vec![101],
        by_item_arrays: vec![vec![]],
        ..Default::default()
    }));
    let mut plan = eliminate_physical_projection(plan, &std::collections::BTreeSet::new());
    let ids = PlanIdAllocator::new();
    for _ in 0..103 {
        ids.alloc();
    }
    tidb_planner_core_operator_physicalop::shuffle::install_receivers(&mut plan, &ids).unwrap();
    assert_eq!(ids.current(), 104);
    tidb_planner_core_operator_physicalop::shuffle::install_receivers(&mut plan, &ids).unwrap();
    assert_eq!(ids.current(), 104, "preparation must be idempotent");
    let PhysicalPlan::Shuffle(shuffle) = plan else {
        unreachable!()
    };
    let receiver = &shuffle.referenced_plan(102).unwrap().children()[0];
    assert!(matches!(receiver, PhysicalPlan::ShuffleReceiver(_)));
    assert_eq!(receiver.id(), 104);
    assert!(receiver.children().is_empty());
    let PhysicalPlan::ShuffleReceiver(receiver) = receiver else {
        unreachable!()
    };
    assert_eq!(receiver.data_source.id(), 101);
    assert!(matches!(
        shuffle.referenced_plan(101).unwrap(),
        PhysicalPlan::Projection(_)
    ));
    assert_eq!(
        shuffle.referenced_plan(101).unwrap().children()[0].id(),
        100
    );
}

#[test]
fn limit_candidates_wrap_uint64_row_bounds_like_go() {
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalLimit, LogicalTopN};
    for (offset, count, expected) in [(0, 10, 10.0), (u64::MAX, 1, 0.0), (u64::MAX, 8, 7.0)] {
        let allocator = PlanIdAllocator::new();
        let limit = LogicalLimit::new(
            BaseLogicalPlan::new(&allocator, LogicalLimit::TYPE, 0),
            offset,
            count,
        );
        let topn = LogicalTopN::new(
            BaseLogicalPlan::new(&allocator, LogicalTopN::TYPE, 0),
            Vec::new(),
            offset,
            count,
        );
        let prop = PhysicalProperty::default();
        for plans in [
            exhaust_physical_plans_4_logical_limit(&limit, &prop, &ExhaustContext { mpp_allowed: true, ..ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator) }),
            exhaust_physical_plans_4_logical_top_n(&topn, &prop, &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator)).0.swap_remove(1),
        ] {
            assert_eq!(plans.len(), 3);
            for plan in plans {
                assert_eq!(
                    plan.base().child_req_prop(0).unwrap().expected_cnt,
                    expected
                );
                let PhysicalPlan::Limit(limit) = plan else {
                    panic!("expected Limit")
                };
                assert_eq!((limit.offset, limit.count), (offset, count));
            }
        }
    }
}

#[test]
fn a_cte_scan_explains_as_cte_full_scan_like_go_master() {
    // Go master `physical_cte.go:60` constructs the CTE scan node with
    // `plancodec.TypeCTE`, and master's `plancodec/id.go:131` defines
    // `TypeCTE = "CTEFullScan"`: `EXPLAIN` shows `CTEFullScan_N` for the scan
    // row while the definition row is `CTE_N` (`CTEDefinition.ExplainID`,
    // `physical_cte.go:178`). Before this correction the Rust tree named the
    // scan row with the logical type, printing `CTE_N` for both rows.
    use std::sync::Arc;
    use tidb_goruntime::sync::RwLock;
    use tidb_planner_core_operator_logicalop::cte::CteClass;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalCTE};

    let allocator = PlanIdAllocator::new();
    let seed = scan(5, &[1]);
    let class = CteClass {
        is_distinct: false,
        seed_part_logical_plan: None,
        recursive_part_logical_plan: None,
        seed_part_physical_plan: Some(Box::new(seed)),
        recursive_part_physical_plan: None,
        id_for_storage: 5,
        opt_flag: 0,
        has_limit: false,
        limit_beg: 0,
        limit_end: 0,
        is_in_apply: false,
        push_down_predicates: Vec::new(),
        column_map: std::collections::BTreeMap::new(),
        is_outer_most_cte: false,
    };
    let lp = LogicalCTE::new(
        BaseLogicalPlan::new(&allocator, LogicalCTE::TYPE, 0),
        Arc::new(RwLock::new(class)),
    );
    let task = find_best_task_4_logical_cte(&lp, &PhysicalProperty::default(), &allocator, &tidb_ranger::points::evaluate_static, None, &crate::task::AttachContext { sctx: &tidb_sessionctx::StmtContext::for_query(), column_ids: None, allocator: &allocator, evaluate: &tidb_ranger::points::evaluate_static }, true)
        .expect("a root CTE build");
    let Some(PhysicalPlan::CTE(built)) = task.plan() else {
        panic!("a PhysicalCTE, got {:?}", task.plan());
    };
    let scan_id = built.base.base.explain_id(false);
    assert!(
        scan_id.starts_with("CTEFullScan_"),
        "the CTE scan row must explain as CTEFullScan_N, got {scan_id}"
    );
    assert_eq!(built.operator_info(), "data:CTE_5");
}

#[test]
fn apply_worker_clone_isolates_nested_owner_cells_and_preserves_internal_aliases() {
    let column = tidb_expr::column::Column::new(1, FieldType::new(FieldTypeCode::LongLong));
    let correlation = tidb_expr::column::CorrelatedColumn::with_value(column, Datum::Int(7));
    let mut base = BasePhysicalPlan::with_id(1, "Apply", 0);
    base.set_children(vec![
        PhysicalPlan::TableDual(Default::default()),
        PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
            exprs: vec![tidb_expr::expression::Expression::CorrelatedColumn(
                correlation.clone(),
            )],
            ..Default::default()
        })),
    ]);
    let source = PhysicalPlan::Apply(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalApply {
        hash_join: PhysicalHashJoin {
            base,
            store_tp: Default::default(),
            mpp_shuffle_join: false,
            ..Default::default()
        },
        outer_schema: vec![correlation.clone()],
        ..Default::default()
    }));
    let cloned = clone_for_apply_worker(&source);
    let PhysicalPlan::Apply(apply) = &cloned else {
        panic!("Apply");
    };
    let PhysicalPlan::Projection(projection) = &cloned.children()[1] else {
        panic!("Projection");
    };
    let tidb_expr::expression::Expression::CorrelatedColumn(expression) = &projection.exprs[0]
    else {
        panic!("correlation");
    };
    assert!(!std::sync::Arc::ptr_eq(
        correlation.data.as_ref().unwrap(),
        apply.outer_schema[0].data.as_ref().unwrap()
    ));
    assert!(std::sync::Arc::ptr_eq(
        expression.data.as_ref().unwrap(),
        apply.outer_schema[0].data.as_ref().unwrap()
    ));
    apply.outer_schema[0].bind(Datum::Int(77));
    assert_eq!(
        *expression.data.as_ref().unwrap().read().unwrap(),
        Datum::Int(77)
    );
    assert_eq!(
        *correlation.data.as_ref().unwrap().read().unwrap(),
        Datum::Int(7)
    );
}

#[test]
fn apply_window_arguments_and_frame_bounds_rebind_to_worker_owned_cells() {
    let column = Column::new(31, FieldType::new(FieldTypeCode::LongLong));
    let correlation =
        tidb_expr::column::CorrelatedColumn::with_value(column.clone(), Datum::Int(7));
    let expression = Expression::CorrelatedColumn(correlation.clone());
    let source = PhysicalPlan::Window(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalWindow {
        window_func_descs: vec![tidb_expression_aggregation::WindowFuncDesc {
            base: tidb_expression_aggregation::BaseFuncDesc {
                name: "sum".into(),
                args: vec![expression.clone()].into(),
                ret_type: column.ret_type.clone().unwrap().into_inner(),
            },
        }],
        frame: Some(tidb_planner_core_operator_logicalop::window::WindowFrame {
            start: Some(tidb_planner_core_operator_logicalop::window::FrameBound {
                calc_funcs: vec![expression],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    assert_eq!(source.extract_correlated_cols().len(), 2);
    let mut worker = clone_for_apply_worker(&source);
    let bindings = extract_cor_columns_by_schema_4_physical_plan(
        &mut worker,
        &Schema::new(vec![column]),
    );
    assert_eq!(bindings.len(), 1);
    bindings[0].bind(Datum::Int(99));
    for occurrence in worker.extract_correlated_cols() {
        assert_eq!(*occurrence.data.unwrap().read().unwrap(), Datum::Int(99));
    }
    assert_eq!(*correlation.data.unwrap().read().unwrap(), Datum::Int(7));
}

#[test]
fn cop_read_size_uses_output_columns_scan_histograms_and_output_cardinality() {
    // Go `getAvgRowSize` reads each column's `Info` type, `TotColSize`,
    // `NullCount`, `TotalRowCount()` and `IsHandle`.
    let column = |code, tot_col_size, is_handle| tidb_stats::column::Column {
        info: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
            field_type: FieldType::new(code),
            ..tidb_model::ColumnInfo::default()
        })),
        histogram: tidb_stats::Histogram {
            tot_col_size,
            buckets: vec![tidb_stats::Bucket {
                count: 100,
                repeat: 0,
                ndv: 0,
                lower_bound: tidb_datatype::Datum::Null,
                upper_bound: tidb_datatype::Datum::Null,
            }].into(),
            ..tidb_stats::Histogram::default()
        },
        stats_version: 1,
        is_handle,
        ..tidb_stats::column::Column::default()
    };
    let mut table = scan(1, &[1, 2]);
    // Go `GetTblStats`: the scan's `TblColHists`.
    let PhysicalPlan::TableScan(ts) = &mut table else {
        unreachable!();
    };
    let hists = tidb_planner_property::stats_info::loaded_hist_coll_for_test(
        false,
        100,
        0,
        [
            (1, column(FieldTypeCode::LongLong, 800, true)),
            (2, column(FieldTypeCode::VarString, 1600, false)),
        ],
        [],
    );
    ts.tbl_col_hists = Some(std::sync::Arc::new(std::sync::Arc::unwrap_or_clone(hists).into()));
    table.set_stats(Some(StatsInfo::new(100.0, [])));
    let mut filtered = selection(2, table);
    filtered
        .base_mut()
        .base
        .set_schema(Some(Schema::new(vec![Column::new(
            2,
            FieldType::new(FieldTypeCode::VarString),
        )])));
    filtered.set_stats(Some(StatsInfo::new(3.0, [])));
    // Go AvgColSizeChunkFormat: 16 - log2(16) + 8, plus a null bitmap bit.
    assert_eq!(filtered.cop_avg_row_size(false, true), 20.125);
    assert_eq!(filtered.cop_net_data_size(false, true), 60.375);
    assert_eq!(filtered.cop_avg_row_size(false, false), 17.0);
    assert_eq!(filtered.cop_net_data_size(false, false), 51.0);
    let mut pseudo = scan(3, &[1, 2]);
    pseudo.set_stats(Some(StatsInfo::new(2.0, [])));
    assert_eq!(pseudo.cop_net_data_size(false, true), 32.5);
    assert_eq!(pseudo.cop_net_data_size(true, false), 36.0);
}

#[test]
fn snapshot_read_policy_point_sizes_follow_go_fast_and_optimizer_plans() {
    let columns = vec![
        Column::new(1, FieldType::new(FieldTypeCode::LongLong)),
        Column::new(2, FieldType::new(FieldTypeCode::LongLong)),
    ];
    for batch in [false, true] {
        for index in [None, Some(2)] {
            for access in [None, Some(columns.clone())] {
                let expected = if access.is_none() {
                    0.0
                } else if index.is_some() {
                    37.0
                } else {
                    29.0
                };
                let plan = if batch {
                    PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(BatchPointGetPlan {
                        masking_exprs: None,
                        access_cols: access.map(|columns| if index.is_some() { tidb_planner_core_operator_physicalop::PointAccessCols::Index(columns.into()) } else { tidb_planner_core_operator_physicalop::PointAccessCols::Row(columns.into()) }),
                        index_id: index,
                        ..Default::default()
                    }))
                } else {
                    PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
                        masking_exprs: None,
                        access_cols: access.map(|columns| if index.is_some() { tidb_planner_core_operator_physicalop::PointAccessCols::Index(columns.into()) } else { tidb_planner_core_operator_physicalop::PointAccessCols::Row(columns.into()) }),
                        index_id: index,
                        ..Default::default()
                    }))
                };
                // Go pseudo width: two 8-byte columns + two flags, plus the
                // 19-byte key; table rows subtract the encoded 8-byte handle.
                assert_eq!(plan.point_avg_row_size(true), expected);
                assert_eq!(plan.point_avg_row_size(false), expected);
            }
        }
    }
}

fn union_scan(id: i32, child: PhysicalPlan) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "UnionScan", 0);
    base.set_children(vec![child]);
    PhysicalPlan::UnionScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalUnionScan {
        base,
        ..PhysicalUnionScan::default()
    }))
}

fn point_get(id: i32) -> PhysicalPlan {
    PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        base: BasePhysicalPlan::with_id(id, "Point_Get", 0),
        ..PointGetPlan::default()
    }))
}

#[test]
fn union_scan_over_a_point_get_is_eliminated() {
    // Go `eliminateUnionScanAndLock`: the point get reads the transaction's
    // own rows, so the union scan above it (even through a selection) goes.
    let plan = eliminate_union_scan_and_lock(selection(3, union_scan(2, point_get(1))), false);
    assert!(matches!(&plan, PhysicalPlan::Selection(_)));
    assert!(matches!(plan.children()[0], PhysicalPlan::PointGet(_)));
    plan.dismantle();
}

#[test]
fn union_scan_over_a_reader_is_kept() {
    let plan = eliminate_union_scan_and_lock(union_scan(2, scan(1, &[1])), false);
    assert!(matches!(&plan, PhysicalPlan::UnionScan(_)));
    plan.dismantle();
}

#[test]
fn union_scan_elimination_stops_at_a_multi_child_operator() {
    // Go's walk does not look inside a node with several children, so a point
    // get under a join does not strip the union scan above the join.
    let plan = eliminate_union_scan_and_lock(
        union_scan(4, hash_join(3, point_get(1), scan(2, &[2]))),
        false,
    );
    assert!(matches!(&plan, PhysicalPlan::UnionScan(_)));
    plan.dismantle();
}

#[test]
fn remove_union_scans_replaces_each_by_its_child() {
    let plan = remove_union_scans(selection(4, union_scan(3, union_scan(2, scan(1, &[1])))));
    assert!(matches!(&plan, PhysicalPlan::Selection(_)));
    assert!(matches!(plan.children()[0], PhysicalPlan::TableScan(_)));
    plan.dismantle();
}

#[test]
fn shallow_clone_keeps_the_lock_a_locking_point_read_takes() {
    use tidb_planner_core_operator_logicalop::SelectLockType;
    let lock = Some((SelectLockType::ForUpdateNoWait, 0));
    let point = PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
        masking_exprs: None,
        base: BasePhysicalPlan::with_id(31, "Point_Get", 0),
        lock: true,
        select_lock: lock,
        ..Default::default()
    }));
    let PhysicalPlan::PointGet(copy) = point.clone_shallow() else {
        unreachable!("a shallow clone keeps the operator");
    };
    assert!(copy.lock && copy.select_lock == lock);
    let batch = PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(BatchPointGetPlan {
        masking_exprs: None,
        base: BasePhysicalPlan::with_id(32, "Batch_Point_Get", 0),
        lock: true,
        select_lock: lock,
        ..Default::default()
    }));
    let PhysicalPlan::BatchPointGet(copy) = batch.clone_shallow() else {
        unreachable!("a shallow clone keeps the operator");
    };
    assert!(copy.lock && copy.select_lock == lock);
}

fn lock_over(id: i32, child: PhysicalPlan, lock_type: tidb_planner_core_operator_logicalop::SelectLockType) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "SelectLock", 0);
    base.set_children(vec![child]);
    PhysicalPlan::Lock(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLock {
        base,
        lock: tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type, ..Default::default() },
        tbl_id2_handle: Default::default(),
        tbl_id2_phys_tbl_id_col: Default::default(),
    }))
}

#[test]
fn a_select_lock_over_a_point_get_becomes_the_point_gets_lock() {
    use tidb_planner_core_operator_logicalop::SelectLockType;
    // Go `eliminateUnionScanAndLock`: inside a transaction the point get
    // takes the lock and both the lock and the union scan above it vanish.
    let plan = eliminate_union_scan_and_lock(
        lock_over(3, union_scan(2, point_get(1)), SelectLockType::ForUpdateNoWait),
        true,
    );
    let PhysicalPlan::PointGet(point) = &plan else {
        panic!("the point get is the root: {:?}", plan.tp());
    };
    assert!(point.lock);
    assert_eq!(point.select_lock, Some((SelectLockType::ForUpdateNoWait, 0)));
    plan.dismantle();
    // Outside one the lock is dropped and the point get does not lock.
    let plan =
        eliminate_union_scan_and_lock(lock_over(3, point_get(1), SelectLockType::ForUpdate), false);
    let PhysicalPlan::PointGet(point) = &plan else {
        panic!("the point get is the root: {:?}", plan.tp());
    };
    assert!(!point.lock && point.select_lock.is_none());
    plan.dismantle();
    // A lock over anything but a point get stays.
    let plan = eliminate_union_scan_and_lock(
        lock_over(3, scan(1, &[1]), SelectLockType::ForUpdate),
        true,
    );
    assert!(matches!(&plan, PhysicalPlan::Lock(_)));
    plan.dismantle();
}

/// Go `TestPhysicalCTEClassSharing` (zzprobe/p01): PhysicalCTE.Clone and
/// ExhaustPhysicalPlans4LogicalCTE retain the logical class pointer.
#[test]
fn test_physical_cte_class_sharing() {
    use std::sync::Arc;
    use tidb_goruntime::sync::RwLock;
    use tidb_planner_core_operator_logicalop::{cte::CteClass, BaseLogicalPlan, LogicalCTE};
    use tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_cte;

    fn send_sync<T: Send + Sync>() {}
    send_sync::<PhysicalPlan>();
    send_sync::<CteClass>();
    assert_eq!(CteClass::default().memory_usage(), 160);
    let allocator = PlanIdAllocator::new();
    let class = Arc::new(RwLock::new(CteClass {
        id_for_storage: 7,
        is_distinct: true,
        seed_part_physical_plan: Some(Box::new(scan(5, &[1]))),
        ..Default::default()
    }));
    let logical = LogicalCTE::new(
        BaseLogicalPlan::new(&allocator, LogicalCTE::TYPE, 0),
        class.clone(),
    );
    let task = find_best_task_4_logical_cte(
        &logical,
        &PhysicalProperty::default(),
        &allocator,
        &tidb_ranger::points::evaluate_static,
        None,
        &crate::task::AttachContext { sctx: &tidb_sessionctx::StmtContext::for_query(), column_ids: None, allocator: &allocator, evaluate: &tidb_ranger::points::evaluate_static },
        true,
    )
    .unwrap();
    let original = task.plan().unwrap();
    let cloned = original.deep_clone();
    let (PhysicalPlan::CTE(original), PhysicalPlan::CTE(cloned)) = (original, &cloned) else {
        panic!("physical CTEs")
    };
    assert!(Arc::ptr_eq(&class, &original.cte));
    assert!(Arc::ptr_eq(&class, &cloned.cte));
    assert!(!std::ptr::eq(
        original.seed_plan.base(),
        cloned.seed_plan.base()
    ));
    // A cached plan can retain the complete class beyond the planning thread.
    let writer = class.clone();
    std::thread::spawn(move || {
        let mut class = writer.write().unwrap();
        class.id_for_storage = 9;
        class.has_limit = true;
        class.limit_beg = 2;
        class.limit_end = 5;
        class.is_in_apply = true;
    })
    .join()
    .unwrap();
    assert_eq!(cloned.operator_info(), "data:CTE_9");
    assert_eq!(
        task.plan().unwrap().memory_usage(),
        original.base.go_schema_producer_memory_usage() + 32
            + original.seed_plan.memory_usage() + class.read().unwrap().memory_usage(),
    );
    let retained = cloned.cte.read().unwrap();
    assert_eq!((retained.limit_beg, retained.limit_end), (2, 5));
    assert!(retained.is_in_apply);
    assert_eq!(
        retained.memory_usage(),
        160 + original.seed_plan.memory_usage()
    );
    drop(retained);
    let storage =
        exhaust_physical_plans_4_logical_cte(&logical, &PhysicalProperty::default(), &ExhaustContext::new(&tidb_sessionctx::StmtContext::for_query(), &allocator))
            .remove(0)
            .deep_clone();
    let PhysicalPlan::CTEStorage(storage) = storage else {
        panic!("CTE storage")
    };
    assert!(Arc::ptr_eq(&class, &storage.cte));
    assert_eq!(storage.explain_id(), "CTE_9");
    assert_eq!(
        PhysicalPlan::CTEStorage(storage.clone()).memory_usage(),
        storage.base.go_schema_producer_memory_usage() + 32 + class.read().unwrap().memory_usage(),
    );
    class.write().unwrap().recursive_part_physical_plan = Some(Box::new(scan(6, &[1])));
    let recursive_task = find_best_task_4_logical_cte(
        &logical,
        &PhysicalProperty::default(),
        &allocator,
        &tidb_ranger::points::evaluate_static,
        None,
        &crate::task::AttachContext { sctx: &tidb_sessionctx::StmtContext::for_query(), column_ids: None, allocator: &allocator, evaluate: &tidb_ranger::points::evaluate_static },
        true,
    ).unwrap();
    let recursive = recursive_task.plan().unwrap();
    let cloned = recursive.deep_clone();
    let (PhysicalPlan::CTE(recursive), PhysicalPlan::CTE(cloned)) = (recursive, cloned) else {
        panic!("recursive CTEs")
    };
    assert!(Arc::ptr_eq(&class, &cloned.cte));
    assert!(!std::ptr::eq(
        recursive.recur_plan.as_ref().unwrap(),
        cloned.recur_plan.as_ref().unwrap(),
    ));
}

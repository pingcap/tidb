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

//! Go `statement_ru_plan_walk_test.go`'s `TestStatementRUCalculationTraversal`
//! over the walk itself: the units each operator occurrence charges from
//! the runtime evidence. Go's fixture adds the statement's frontend and
//! coprocessor-response units on top; these cases assert the walk's.

use super::*;
use std::time::Duration;
use tidb_execdetails::runtime_stats::{HashStateRuntimeStats, JoinedRowsRuntimeStats, WriteRuntimeStats};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_planner::flat_plan::flatten_physical_plan;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, ColWithCmpFuncManager, IndexJoinCompareOp, PhysicalDmlRoot, PhysicalHashJoin, PhysicalIndexHashJoin,
    PhysicalIndexJoin, PhysicalLimit, PhysicalLock, PhysicalMemTable, PhysicalMergeJoin, PhysicalProjection,
    PhysicalSelection, PhysicalSort, PhysicalTableReader, PhysicalTableScan, PhysicalTopN,
};

fn node(id: i32, tp: &str, children: Vec<PhysicalPlan>) -> BasePhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, tp, 0);
    base.set_children(children);
    base
}

fn column() -> Expression {
    Expression::Column(Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))
}

fn eq() -> tidb_expr::expression::ScalarFunction {
    let long = || tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
    tidb_expr::new_function_base(
        &tidb_exprctx::NoColumns,
        "eq",
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny),
        vec![Expression::Column(Column::new(1, long())), Expression::Column(Column::new(2, long()))],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap()
}

fn reader(reader_id: i32, scan_id: i32) -> PhysicalPlan {
    PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: node(reader_id, "TableReader", Vec::new()),
        table_plan: Some(Box::new(PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
            base: node(scan_id, "TableFullScan", Vec::new()),
            store_type: StoreType::TiKv,
            ..Default::default()
        })))),
        store_type: StoreType::TiKv,
        read_req_type: ReadReqType::Cop,
        ..Default::default()
    }))
}

fn record_root_rows(coll: &RuntimeStatsColl, plan_id: i64, rows: i64) {
    coll.get_basic_runtime_stats(plan_id, true).unwrap().record(Duration::ZERO, rows);
}

fn walk(plan: &PhysicalPlan, coll: Option<&RuntimeStatsColl>) -> (StatementRuOperatorResult, StatementRuCalculator) {
    let flat = flatten_physical_plan(plan, false, &[]);
    let mut calculator = StatementRuCalculator::default();
    let mut operator_rus = None;
    let result = calculate_statement_ru_plan_child_first(
        &flat.main,
        0,
        coll,
        &mut calculator,
        10,
        true,
        StmtUnits::default(),
        &mut operator_rus,
    );
    (result, calculator)
}

// "MemTable and Lock preserve child work".
#[test]
fn test_memtable_and_lock_preserve_child_work() {
    let memtable = PhysicalPlan::MemTable(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalMemTable { base: node(3, "MemTableScan", Vec::new()), ..Default::default() }));
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: node(2, "Projection", vec![memtable]),
        exprs: vec![column()],
        ..Default::default()
    }));
    let lock = PhysicalPlan::Lock(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLock { base: node(1, "SelectLock", vec![projection]), ..Default::default() }));
    for rows in [0, 3] {
        let coll = RuntimeStatsColl::new(None);
        for id in 1..=3 {
            record_root_rows(&coll, id, rows);
        }
        let (result, calculator) = walk(&lock, Some(&coll));
        assert_eq!(result.state, StatementRuOperatorState::Complete);
        assert_eq!(result.output_rows, rows);
        assert_eq!(calculator.units, StmtUnits { cpu_work: rows as f64, operator_num: 3.0, ..StmtUnits::default() });
    }
}

// "DML requires typed processed work".
#[test]
fn test_dml_requires_typed_processed_work() {
    let plan = PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalDmlRoot {
        base: node(9, "Insert", Vec::new()),
        go_operator: "Insert".to_owned(),
        plan_id: 9,
        ..Default::default()
    }));
    for (name, stats, want) in [
        ("missing", None, StatementRuOperatorState::Unsupported),
        ("zero", Some(0.0), StatementRuOperatorState::Complete),
        ("processed", Some(6.0), StatementRuOperatorState::Complete),
        ("negative", Some(-1.0), StatementRuOperatorState::Invalid),
        ("overflow", Some(f64::INFINITY), StatementRuOperatorState::Invalid),
    ] {
        let coll = RuntimeStatsColl::new(None);
        if let Some(cpu_work) = stats {
            coll.register_stats(9, Box::new(WriteRuntimeStats { cpu_work }));
        }
        let (result, calculator) = walk(&plan, Some(&coll));
        assert_eq!(result.state, want, "{name}");
        if want == StatementRuOperatorState::Complete {
            assert_eq!(calculator.units.cpu_work, stats.unwrap(), "{name}");
        }
    }
    let (result, _) = walk(&plan, None);
    assert_eq!(result.state, StatementRuOperatorState::Unsupported);
}

fn join(kind: &str, other_conditions: usize) -> PhysicalPlan {
    let children = vec![reader(2, 3), reader(4, 5)];
    let conditions = |n: usize| vec![column(); n];
    let index_join = |outer_join_keys: usize, outer_hash_keys: usize| PhysicalIndexJoin {
        base: node(1, "IndexJoin", children.clone()),
        inner_child_idx: 1,
        outer_join_keys: vec![Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)); outer_join_keys],
        outer_hash_keys: vec![Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)); outer_hash_keys],
        left_conditions: conditions(2),
        right_conditions: conditions(3),
        other_conditions: conditions(other_conditions),
        compare_filters: Some(ColWithCmpFuncManager {
            target_col: Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)),
            target_index_offset: 0,
            col_length: 0,
            ops: vec![IndexJoinCompareOp::Ge; 5],
            args: Vec::new(),
        }),
        ..Default::default()
    };
    match kind {
        "hash" => PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
            base: node(1, "HashJoin", children.clone()),
            inner_child_idx: 1,
            equal_conditions: vec![eq().into()],
            na_equal_conditions: vec![eq().into(), eq().into()],
            left_conditions: conditions(2),
            right_conditions: conditions(3),
            other_conditions: conditions(other_conditions),
            ..Default::default()
        })),
        "merge" => PhysicalPlan::MergeJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalMergeJoin {
            base: node(1, "MergeJoin", children.clone()),
            compare_funcs: vec![tidb_expr::builtin_compare::CompareFunc::Int],
            left_conditions: conditions(2),
            right_conditions: conditions(3),
            other_conditions: conditions(other_conditions),
            ..Default::default()
        })),
        "index" => PhysicalPlan::IndexJoin(tidb_planner_core_operator_physicalop::PlanBox::new(index_join(1, 0))),
        "index_hash" => PhysicalPlan::IndexHashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexHashJoin {
            physical_index_join: index_join(0, 1),
            ..Default::default()
        })),
        _ => unreachable!(),
    }
}

fn record_join_rows(coll: &RuntimeStatsColl, joined: i64) {
    record_root_rows(coll, 2, 3);
    record_root_rows(coll, 4, 2);
    record_root_rows(coll, 1, 4);
    coll.register_stats(1, Box::new(JoinedRowsRuntimeStats { rows: joined }));
}

// "Join formula counts every expression family".
#[test]
fn test_join_formula_counts_every_expression_family() {
    for (kind, expression_count, other_count) in [("hash", 12.0, 4.0), ("merge", 10.0, 4.0), ("index", 15.0, 4.0), ("index_hash", 15.0, 4.0)] {
        let plan = join(kind, 4);
        let coll = RuntimeStatsColl::new(None);
        record_join_rows(&coll, 4);
        if kind == "hash" {
            let state = HashStateRuntimeStats::new();
            state.add_rows(2);
            coll.register_stats(1, Box::new(state));
        }
        let (result, calculator) = walk(&plan, Some(&coll));
        assert_eq!(result.state, StatementRuOperatorState::Complete, "{kind}");
        assert_eq!(calculator.units.cpu_work, 5.0 * (expression_count - other_count) + 4.0 * other_count, "{kind}");
        assert_eq!(calculator.units.join_output_rows, 4.0, "{kind}");
        assert_eq!(calculator.units.hash_state_rows, if kind == "hash" { 2.0 } else { 0.0 }, "{kind}");
        // The join and the two pushed scans; the readers count their
        // pushed operators, not themselves (Go master 7c8e52827d).
        assert_eq!(calculator.units.operator_num, 3.0, "{kind}");
    }
}

// "Join residual work": candidates that all fail the residual filter
// still price its evaluation; a negative count fails closed.
#[test]
fn test_join_residual_work() {
    for kind in ["hash", "merge", "index", "index_hash"] {
        for candidate_rows in [0_i64, 1, 12, -1] {
            for other_count in [0_usize, 1, 3] {
                let mut plan = join(kind, other_count);
                // Only the residual conditions: the other expression
                // families of the formula cases are dropped.
                match &mut plan {
                    PhysicalPlan::HashJoin(join) => {
                        join.na_equal_conditions.clear();
                        join.left_conditions.clear();
                        join.right_conditions.clear();
                    }
                    PhysicalPlan::MergeJoin(join) => {
                        join.left_conditions.clear();
                        join.right_conditions.clear();
                    }
                    PhysicalPlan::IndexJoin(join) => {
                        join.left_conditions.clear();
                        join.right_conditions.clear();
                        join.compare_filters = None;
                    }
                    PhysicalPlan::IndexHashJoin(join) => {
                        join.physical_index_join.left_conditions.clear();
                        join.physical_index_join.right_conditions.clear();
                        join.physical_index_join.compare_filters = None;
                    }
                    _ => unreachable!(),
                }
                let coll = RuntimeStatsColl::new(None);
                record_root_rows(&coll, 2, 3);
                record_root_rows(&coll, 4, 4);
                // All candidates fail the residual filter: output cannot
                // price the work.
                record_root_rows(&coll, 1, 0);
                coll.register_stats(1, Box::new(JoinedRowsRuntimeStats { rows: candidate_rows }));
                let (result, calculator) = walk(&plan, Some(&coll));
                let case = format!("{kind} pairs {candidate_rows} expressions {other_count}");
                if candidate_rows < 0 {
                    assert_eq!(result.state, StatementRuOperatorState::Invalid, "{case}");
                    continue;
                }
                assert_eq!(result.state, StatementRuOperatorState::Complete, "{case}");
                assert_eq!(calculator.units.cpu_work, 7.0 + candidate_rows as f64 * other_count as f64, "{case}");
                assert_eq!(calculator.units.join_output_rows, candidate_rows as f64, "{case}");
            }
        }
    }
}

// "HashJoin fails closed on invalid state", "Join counts missing child
// rows as zero", "Join fails closed on FULL OUTER source drift".
#[test]
fn test_join_state_and_type_contracts() {
    let coll = RuntimeStatsColl::new(None);
    record_join_rows(&coll, 4);
    let state = HashStateRuntimeStats::new();
    state.add_rows(1 << 63);
    coll.register_stats(1, Box::new(state));
    assert_eq!(walk(&join("hash", 4), Some(&coll)).0.state, StatementRuOperatorState::Invalid);

    let coll = RuntimeStatsColl::new(None);
    record_root_rows(&coll, 2, 3);
    record_root_rows(&coll, 1, 4);
    coll.register_stats(1, Box::new(JoinedRowsRuntimeStats { rows: 4 }));
    let mut plan = join("merge", 4);
    if let PhysicalPlan::MergeJoin(join) = &mut plan {
        join.left_conditions.clear();
        join.right_conditions.clear();
        join.other_conditions.clear();
    }
    let (result, calculator) = walk(&plan, Some(&coll));
    assert_eq!(result.state, StatementRuOperatorState::Complete);
    assert_eq!(calculator.units.cpu_work, 3.0);
    assert_eq!(calculator.units.join_output_rows, 4.0);

    let mut plan = join("hash", 4);
    if let PhysicalPlan::HashJoin(join) = &mut plan {
        join.join_type = LogicalJoinType::FullOuter;
    }
    let coll = RuntimeStatsColl::new(None);
    record_join_rows(&coll, 4);
    assert_eq!(walk(&plan, Some(&coll)).0.state, StatementRuOperatorState::Unsupported);
}

// "root Selection / Sort / TopN / Limit use direct child output rows",
// "root TopN count zero ignores offset", "offset plus count overflow fails
// closed".
#[test]
fn test_root_operators_use_direct_child_output_rows() {
    let wrap = |plan: PhysicalPlan| -> PhysicalPlan { plan };
    let coll = RuntimeStatsColl::new(None);
    record_root_rows(&coll, 2, 8);
    record_root_rows(&coll, 1, 3);
    let child = || reader(2, 3);
    let cases: Vec<(&str, PhysicalPlan, StatementRuOperatorState, f64)> = vec![
        (
            "selection",
            PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection { base: node(1, "Selection", vec![child()]), conditions: vec![column(); 2].into(), ..Default::default() })),
            StatementRuOperatorState::Complete,
            16.0,
        ),
        (
            "sort",
            PhysicalPlan::Sort(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSort { base: node(1, "Sort", vec![child()]), ..Default::default() })),
            StatementRuOperatorState::Complete,
            8.0 * 8f64.log2(),
        ),
        (
            "topn",
            PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTopN { base: node(1, "TopN", vec![child()]), offset: 1, count: 2, ..Default::default() })),
            StatementRuOperatorState::Complete,
            8.0 * 3f64.log2(),
        ),
        (
            "topn count zero",
            PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTopN { base: node(1, "TopN", vec![child()]), offset: u64::MAX, count: 0, ..Default::default() })),
            StatementRuOperatorState::Complete,
            0.0,
        ),
        (
            "topn overflow",
            PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTopN { base: node(1, "TopN", vec![child()]), offset: u64::MAX, count: 1, ..Default::default() })),
            StatementRuOperatorState::Invalid,
            0.0,
        ),
        (
            "limit",
            PhysicalPlan::Limit(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalLimit { base: node(1, "Limit", vec![child()]), count: 1, ..Default::default() })),
            StatementRuOperatorState::Complete,
            8.0,
        ),
    ];
    for (name, plan, state, cpu_work) in cases {
        let (result, calculator) = walk(&wrap(plan), Some(&coll));
        assert_eq!(result.state, state, "{name}");
        if state == StatementRuOperatorState::Complete {
            assert_eq!(result.output_rows, 3, "{name}");
            assert!((calculator.units.cpu_work - cpu_work).abs() < 1e-9, "{name}: {}", calculator.units.cpu_work);
        }
    }
}

// Go `validateStatementRUFlatTree`: duplicate, backward and unreachable
// children fail closed.
#[test]
fn test_validate_statement_ru_flat_tree() {
    let plan = join("hash", 0);
    let flat = flatten_physical_plan(&plan, false, &[]);
    assert!(validate_statement_ru_flat_tree(&flat.main));
    let mut broken = flat.main.clone();
    broken[0].children_idx = vec![1, 1];
    assert!(!validate_statement_ru_flat_tree(&broken));
    let mut broken = flat.main.clone();
    broken[0].children_idx = vec![1];
    assert!(!validate_statement_ru_flat_tree(&broken));
    assert!(!validate_statement_ru_flat_tree(&Vec::new()));
}

#[test]
fn test_statement_ru_sort_work() {
    assert_eq!(statement_ru_sort_work(0, 5), 0.0);
    assert_eq!(statement_ru_sort_work(5, 0), 0.0);
    assert_eq!(statement_ru_sort_work(1, 1), 1.0);
    assert!((statement_ru_sort_work(8, 8) - 24.0).abs() < 1e-12);
    assert!((statement_ru_sort_work(8, 2) - 8.0).abs() < 1e-12);
}

/// Go `recordCopRows`: one complete cop response summary with `rows`.
fn record_cop_rows(coll: &RuntimeStatsColl, plan_id: i64, rows: u64) {
    coll.record_expected_cop_response_summaries(&[plan_id]);
    coll.record_one_cop_task(
        plan_id,
        StoreType::TiKv,
        &tidb_proto::ExecutorExecutionSummary {
            time_processed_ns: Some(0),
            num_produced_rows: Some(rows),
            num_iterations: Some(0),
            concurrency: Some(0),
            ..Default::default()
        },
    );
}

// Go master 7c8e52827d "<kind> requires observed empty outer to skip probe":
// an index join whose outer side was observed empty never started its probe.
#[test]
fn test_index_join_requires_observed_empty_outer_to_skip_probe() {
    for kind in ["index", "index_hash"] {
        let plan = join(kind, 0);
        let coll = RuntimeStatsColl::new(None);
        record_root_rows(&coll, 1, 0);
        coll.register_stats(1, Box::new(JoinedRowsRuntimeStats { rows: 0 }));
        let (result, calculator) = walk(&plan, Some(&coll));
        assert_eq!(result.state, StatementRuOperatorState::Complete, "{kind}");
        assert_eq!(calculator.units.operator_num, 3.0, "{kind}");
        record_root_rows(&coll, 2, 0);
        let (result, calculator) = walk(&plan, Some(&coll));
        assert_eq!(result.state, StatementRuOperatorState::Complete, "{kind}");
        assert_eq!(calculator.units.operator_num, 2.0, "{kind}");
    }
}

// Go master 7c8e52827d "IndexLookup counts only executed request branches".
#[test]
fn test_index_lookup_counts_only_executed_request_branches() {
    for (name, build_rows, probe_observed, partial, want) in [
        ("empty build", 0, false, false, 1.0),
        ("nonempty build", 1, true, false, 2.0),
        ("incomplete empty build", 0, false, true, 2.0),
        ("observed empty probe", 0, true, false, 2.0),
        // A recorded probe response is evidence of execution, even without
        // an expected summary.
        ("probe scan detail only", 0, false, false, 2.0),
    ] {
        let plan = PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexLookUpReader {
            base: node(1, "IndexLookUp", Vec::new()),
            index_plan: Some(Box::new(PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
                base: node(2, "IndexFullScan", Vec::new()),
                ..Default::default()
            })))),
            table_plan: Some(Box::new(PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
                base: node(3, "TableRowIDScan", Vec::new()),
                store_type: StoreType::TiKv,
                ..Default::default()
            })))),
            ..Default::default()
        }));
        let coll = RuntimeStatsColl::new(None);
        record_root_rows(&coll, 1, 0);
        record_cop_rows(&coll, 2, build_rows);
        if partial {
            coll.record_expected_cop_response_summaries(&[2]);
        }
        if probe_observed {
            record_cop_rows(&coll, 3, 0);
        }
        if name == "probe scan detail only" {
            coll.record_cop_stats(
                3,
                StoreType::TiKv,
                Some(&tikv_client::util::ScanDetail::default()),
                Default::default(),
                None,
                None,
            );
        }
        let (result, calculator) = walk(&plan, Some(&coll));
        assert_eq!(result.state, StatementRuOperatorState::Complete, "{name}");
        assert_eq!(calculator.units.operator_num, want, "{name}");
    }
}

// Go master 7c8e52827d: an IndexReader counts its pushed scan, not itself.
#[test]
fn test_index_reader_counts_its_pushed_scan() {
    let plan = PhysicalPlan::IndexReader(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexReader {
        base: node(1, "IndexReader", Vec::new()),
        index_plan: Some(Box::new(PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
            base: node(2, "IndexFullScan", Vec::new()),
            ..Default::default()
        })))),
        ..Default::default()
    }));
    let coll = RuntimeStatsColl::new(None);
    record_root_rows(&coll, 1, 1);
    record_cop_rows(&coll, 2, 1);
    let (result, calculator) = walk(&plan, Some(&coll));
    assert_eq!(result.state, StatementRuOperatorState::Complete);
    assert_eq!(calculator.units.operator_num, 1.0);
}

fn text_column() -> Column {
    Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString))
}

fn md5() -> Expression {
    let tp = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    tidb_expr::new_function_base(&tidb_exprctx::NoColumns, "md5", tp, vec![Expression::Column(text_column())]).unwrap()
}

// "projection hash work after fractional sort".
#[test]
fn test_projection_hash_work_after_fractional_sort() {
    let _formula = crate::statement_ru_reporting::tests::use_statement_ru_formula(
        "cpu_work + 4 * expr_hash + operator_num",
        "0",
        "0",
    );
    let memtable = PhysicalPlan::MemTable(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalMemTable {
        base: node(3, "MemTableScan", Vec::new()),
        ..Default::default()
    }));
    let sort = PhysicalPlan::Sort(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSort {
        base: node(2, "Sort", vec![memtable]),
        ..Default::default()
    }));
    let projection = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalProjection {
        base: node(1, "Projection", vec![sort]),
        exprs: vec![md5()],
        ..Default::default()
    }));
    let coll = RuntimeStatsColl::new(None);
    for id in 1..=3 {
        record_root_rows(&coll, id, 5);
    }
    let (finalized, operators, ok) = calculate_statement_ru_with_operators(
        &flatten_physical_plan(&projection, false, &[]),
        StatementRuPlanInfo::default(),
        Some(&coll),
        None,
        StatementRuWriteSnapshot::default(),
        StatementRuCalculationSetup { full_report: true, frontend_compile_bytes: 0.0 },
        true,
    );
    assert!(ok);
    assert_eq!(finalized.units.expr.hash, 5.0);
    let reported = finalized
        .report
        .as_ref()
        .unwrap()
        .entries()
        .iter()
        .find(|entry| entry.operator == StatementRuOperator::Projection)
        .unwrap();
    assert_eq!((reported.engine, reported.units.expr.hash), (StatementRuEngine::TiDb, 5.0));
    let operators = operators.unwrap();
    assert!((operators.main[0].self_ru - 26.0).abs() < 1e-9, "{:?}", operators.main[0]);
    assert!((operators.main[0].cum_ru - finalized.result.total_ru).abs() < 1e-9, "{:?}", operators.main[0]);
}

// "<kind> range expression without candidates", and more range builds than
// outer rows, which a partitioned inner side makes.
#[test]
fn test_index_join_range_expression_without_candidates() {
    for kind in ["index", "index_hash"] {
        for (range_rows, evaluations) in [(0, 3.0), (1, 3.0), (5, 5.0), (usize::MAX, 0.0)] {
            let mut plan = join(kind, 0);
            let index_join = match &mut plan {
                PhysicalPlan::IndexJoin(join) => &mut **join,
                PhysicalPlan::IndexHashJoin(join) => &mut join.physical_index_join,
                _ => unreachable!(),
            };
            index_join.left_conditions.clear();
            index_join.right_conditions.clear();
            index_join.compare_filters = Some(ColWithCmpFuncManager {
                target_col: text_column(),
                target_index_offset: 0,
                col_length: 0,
                ops: vec![IndexJoinCompareOp::Gt],
                args: vec![md5()],
            });
            let coll = RuntimeStatsColl::new(None);
            record_root_rows(&coll, 2, 3);
            record_root_rows(&coll, 4, 0);
            record_root_rows(&coll, 1, 0);
            coll.record_index_join_range_rows(1, range_rows);
            let (result, calculator) = walk(&plan, Some(&coll));
            if range_rows == usize::MAX {
                assert_eq!(result.state, StatementRuOperatorState::Invalid, "{kind}");
                continue;
            }
            assert_eq!(result.state, StatementRuOperatorState::Complete, "{kind}");
            // The key and the comparison per input row, the range argument
            // per range build.
            assert_eq!(calculator.units.cpu_work, 6.0 + evaluations, "{kind} {range_rows}");
            assert_eq!(calculator.units.expr.hash, evaluations, "{kind} {range_rows}");
            assert_eq!(calculator.units.operator_num, 3.0, "{kind}");
        }
    }
}

// "root Window": functions, partition/order keys, bounds and their casts.
#[test]
fn test_window_expression_work() {
    use tidb_planner_core_operator_logicalop::window::{FrameBound, WindowFrame};
    let order_col = Column::new(1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
    let decimal_bound = tidb_expr::builtin_cast::build_cast_function(
        &tidb_expr::wrap_cast::ColumnsBuildContext(&tidb_exprctx::NoColumns),
        Expression::Column(order_col.clone()),
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::NewDecimal),
    )
    .unwrap();
    let bound = |calc: Expression| {
        let mut bound = FrameBound { calc_funcs: vec![calc], ..FrameBound::default() };
        bound.update_compare_cols(&tidb_exprctx::NoColumns, std::slice::from_ref(&order_col)).unwrap();
        bound
    };
    let func = || tidb_expression_aggregation::WindowFuncDesc {
        base: tidb_expression_aggregation::BaseFuncDesc {
            name: "row_number".into(),
            args: Vec::new().into(),
            ret_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        },
    };
    let item = || tidb_planner_property::ColumnSortItem { col: order_col.clone(), desc: false };
    let window = PhysicalPlan::Window(tidb_planner_core_operator_physicalop::PlanBox::new(
        tidb_planner_core_operator_physicalop::PhysicalWindow {
            base: node(1, "Window", vec![reader(2, 3)]),
            window_func_descs: vec![func(), func()],
            partition_by: vec![item()],
            order_by: vec![item()],
            frame: Some(WindowFrame {
                start: Some(bound(decimal_bound)),
                end: Some(bound(Expression::Column(order_col.clone()))),
                ..WindowFrame::default()
            }),
            ..Default::default()
        },
    ));
    let coll = RuntimeStatsColl::new(None);
    record_root_rows(&coll, 2, 8);
    let (result, calculator) = walk(&window, Some(&coll));
    assert_eq!(result.state, StatementRuOperatorState::Complete);
    assert_eq!(calculator.units.cpu_work, 8.0 * (2.0 + 2.0 + 2.0 + 1.0));
}

// "TiKV TopN": a pushed TopN evaluates its ordering expressions per row.
#[test]
fn test_cop_topn_ordering_expressions() {
    let mut plan = reader(1, 2);
    let PhysicalPlan::TableReader(table_reader) = &mut plan else { unreachable!() };
    let scan = *table_reader.table_plan.take().unwrap();
    let by = |expr| tidb_expression_aggregation::ByItems { expr, desc: false, nulls_high: false };
    table_reader.table_plan = Some(Box::new(PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTopN {
        base: node(3, "TopN", vec![scan]),
        by_items: vec![by(md5()), by(Expression::Column(text_column()))],
        count: 8,
        ..Default::default()
    }))));
    let coll = RuntimeStatsColl::new(None);
    record_cop_rows(&coll, 2, 100);
    let (result, calculator) = walk(&plan, Some(&coll));
    assert_eq!(result.state, StatementRuOperatorState::Complete);
    assert_eq!(calculator.units.cpu_work, 300.0 + 100.0);
    assert_eq!(calculator.units.expr.hash, 100.0);
    assert_eq!(calculator.compute[StatementRuEngine::TiKv as usize].expr.hash, 100.0);
}

// Go TestStatementRUMPPPublication's residual work: an MPP join evaluates
// the other conditions per candidate pair, and a deferred constant travels
// as its value.
#[test]
fn test_mpp_join_residual_expression_work() {
    let scan = |id| PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
        base: node(id, "TableFullScan", Vec::new()),
        store_type: StoreType::TiFlash,
        ..Default::default()
    }));
    let text = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    let mut deferred = tidb_expr::constant::Constant::new(tidb_datatype::Datum::new_string_datum("abc"), text);
    deferred.deferred_expr = Some(Box::new(md5()));
    let deferred = Expression::Constant(deferred);
    let join = PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
        base: node(2, "HashJoin", vec![scan(3), scan(4)]),
        inner_child_idx: 1,
        equal_conditions: vec![eq().into()],
        other_conditions: vec![deferred, md5()],
        ..Default::default()
    }));
    let plan = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: node(1, "TableReader", Vec::new()),
        table_plan: Some(Box::new(join)),
        store_type: StoreType::TiFlash,
        read_req_type: ReadReqType::Mpp,
        ..Default::default()
    }));
    let coll = RuntimeStatsColl::new(None);
    for (id, name, rows, joined) in [(3, "TableFullScan", 5, 0), (4, "TableFullScan", 14, 0), (2, "HashJoin", 9, 20)] {
        coll.record_tiflash_execution_summaries(
            &[2, 3, 4],
            &[tidb_proto::ExecutorExecutionSummary {
                executor_id: Some(format!("{name}_{id}")),
                num_produced_rows: Some(rows),
                tiflash_join_stats: Some(tidb_proto::tipb::TiFlashJoinStats { joined_rows: Some(joined) }),
                ..Default::default()
            }],
        );
    }
    let _formula = crate::statement_ru_reporting::tests::use_statement_ru_formula("0", "0", "4 * expr_hash");
    let (priced, ok) = calculate_statement_ru(
        &flatten_physical_plan(&plan, false, &[]),
        StatementRuPlanInfo::default(),
        Some(&coll),
        None,
        StatementRuWriteSnapshot::default(),
        StatementRuCalculationSetup::default(),
        true,
    );
    assert!(ok, "{:?}", priced.failure);
    assert_eq!(priced.units.cpu_work, 19.0 + 20.0 * 2.0);
    assert_eq!(priced.units.join_output_rows, 20.0);
    assert_eq!(priced.units.expr.hash, 20.0);
    assert_eq!((priced.engine_ru.tiflash, priced.result.total_ru), (80.0, 80.0));
}

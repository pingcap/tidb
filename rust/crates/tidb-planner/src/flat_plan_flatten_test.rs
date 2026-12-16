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

//! Written tests for Go `FlattenPhysicalPlan`'s layout: Go has no unit test
//! of its own, its consumers (EXPLAIN, binary plans, statement RU) read it.

use super::*;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, PhysicalHashJoin, PhysicalIndexLookUpReader, PhysicalIndexScan, PhysicalSelection,
    PhysicalTableReader, PhysicalTableScan,
};

fn node(id: i32, tp: &str, children: Vec<PhysicalPlan>) -> BasePhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, tp, 0);
    base.set_children(children);
    base
}

fn table_scan(id: i32) -> PhysicalPlan {
    PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan { base: node(id, "TableFullScan", Vec::new()), ..Default::default() }))
}

fn plan() -> PhysicalPlan {
    // HashJoin_1
    // ├─TableReader_2 (outer, probe)
    // │ └─Selection_3 cop[tikv]
    // │   └─TableFullScan_4 cop[tikv]
    // └─IndexLookUp_5 (inner, build)
    //   ├─IndexRangeScan_6(Build) cop[tikv]
    //   └─TableRowIDScan_7(Probe) cop[tikv]
    let selection = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
        base: node(3, "Selection", vec![table_scan(4)]),
        ..Default::default()
    }));
    let reader = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base: node(2, "TableReader", Vec::new()),
        table_plan: Some(Box::new(selection)),
        store_type: StoreType::TiKv,
        read_req_type: ReadReqType::Cop,
        ..Default::default()
    }));
    let lookup = PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexLookUpReader {
        base: node(5, "IndexLookUp", Vec::new()),
        index_plan: Some(Box::new(PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
            base: node(6, "IndexRangeScan", Vec::new()),
            ..Default::default()
        })))),
        table_plan: Some(Box::new(table_scan(7))),
        ..Default::default()
    }));
    PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalHashJoin {
        base: node(1, "HashJoin", vec![reader, lookup]),
        inner_child_idx: 1,
        use_outer_to_build: false,
        ..Default::default()
    }))
}

fn ids(tree: &FlatPlanTree<'_>) -> Vec<i32> {
    tree.iter().map(|op| op.origin.id()).collect()
}

#[test]
fn flatten_physical_plan_keeps_preorder_children_tasks_and_labels() {
    let plan = plan();
    let flat = flatten_physical_plan(&plan, false, &[]);
    let main = &flat.main;
    assert_eq!(ids(main), vec![1, 2, 3, 4, 5, 6, 7]);
    assert!(main[0].origin.is_plan(&plan));
    assert_eq!(main[0].children_idx, vec![1, 4]);
    assert_eq!(main[0].children_end_idx, 6);
    // Go: the outer child is the probe side, listed first, so the driver
    // sides are reversed for display.
    assert!(main[0].need_reverse_driver_side);
    assert_eq!(main[1].label, FlatOperatorLabel::ProbeSide);
    assert_eq!(main[4].label, FlatOperatorLabel::BuildSide);
    // The reader's subtree runs in cop[tikv].
    assert!(main[1].is_root);
    assert_eq!(main[1].children_idx, vec![2]);
    for op in &main[2..4] {
        assert!(!op.is_root);
        assert_eq!((op.store_type, op.req_type), (StoreType::TiKv, ReadReqType::Cop));
        assert_eq!(op.label, FlatOperatorLabel::Empty);
    }
    assert_eq!(main[2].children_idx, vec![3]);
    // The index lookup's build and probe requests; the probe is the inner
    // lookup child.
    assert_eq!(main[4].children_idx, vec![5, 6]);
    assert_eq!((main[5].label, main[5].is_inl_probe_child), (FlatOperatorLabel::BuildSide, false));
    assert_eq!((main[6].label, main[6].is_inl_probe_child), (FlatOperatorLabel::ProbeSide, true));
    assert_eq!(main.iter().map(|op| op.depth).collect::<Vec<_>>(), vec![0, 1, 2, 3, 1, 2, 2]);
    assert!(flat.ctes.is_empty() && flat.scalar_sub_queries.is_empty());

    // buildSideFirst puts the build side first instead.
    let flat = flatten_physical_plan(&plan, true, &[]);
    assert_eq!(ids(&flat.main), vec![1, 5, 6, 7, 2, 3, 4]);
    assert!(!flat.main[0].need_reverse_driver_side);
    assert_eq!(flat.main[0].children_idx, vec![1, 4]);
    assert_eq!(flat.main[1].label, FlatOperatorLabel::BuildSide);
}

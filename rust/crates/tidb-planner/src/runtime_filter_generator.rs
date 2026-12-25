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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `RuntimeFilterGenerator` (`pkg/planner/core/runtime_filter_generator.go`):
//! a TiFlash hash join's equal conditions become runtime filters, assigned to
//! the table scans of the join's own fragment that output the probe side's
//! column.
//!
//! Go links the filter, its join and its scan by pointers. Here the walk
//! records which filters each plan id got, and the plans receive their copies
//! afterwards.

use std::collections::HashMap;

use tidb_datatype::FieldTypeCode;
use tidb_expr::expr_util::extract::extract_columns_from_col_op_col;
use tidb_expr::expression::SharedScalarFunction;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::runtime_filter::RuntimeFilter;
use tidb_planner_core_operator_physicalop::{PhysicalHashJoin, PhysicalPlan, PhysicalTableScan};
use tidb_variable::session_vars::{RuntimeFilterMode, RuntimeFilterType};

use crate::optimizer::OptimizeContext;

/// Go `generateRuntimeFilter` (`optimizer.go`).
pub(crate) fn generate_runtime_filter<C: OptimizeContext>(ctx: &C, plan: &mut PhysicalPlan) {
    let rf_types = ctx.runtime_filter_types();
    if rf_types.is_empty() || ctx.in_restricted_sql() {
        return;
    }
    let mut generator = RuntimeFilterGenerator {
        rf_types,
        filters: Vec::new(),
        column_unique_id_to_rf: HashMap::new(),
        assigned: HashMap::new(),
    };
    generator.generate_runtime_filter(plan);
    let RuntimeFilterGenerator { filters, assigned, .. } = generator;
    if assigned.is_empty() {
        return;
    }
    let filters: Vec<RuntimeFilter> = filters.into_iter().map(|(filter, _)| filter).collect();
    set_runtime_filter_lists(plan, &filters, &assigned);
}

/// Go `RuntimeFilterGenerator`.
struct RuntimeFilterGenerator<'a> {
    rf_types: &'a [RuntimeFilterType],
    /// Every filter with its Go `BuildNode`; the id is the position.
    filters: Vec<(RuntimeFilter, &'a PhysicalPlan)>,
    column_unique_id_to_rf: HashMap<i64, Vec<usize>>,
    /// Go's `runtimeFilterList` of each join and scan, by plan id.
    assigned: HashMap<i32, Vec<usize>>,
}

impl<'a> RuntimeFilterGenerator<'a> {
    /// Go `GenerateRuntimeFilter`: a preorder walk, so a join's filters exist
    /// when its scans are reached.
    fn generate_runtime_filter(&mut self, plan: &'a PhysicalPlan) {
        match plan {
            PhysicalPlan::HashJoin(join) => self.generate_runtime_filter_interval(plan, join),
            PhysicalPlan::TableScan(scan) => self.assign_runtime_filter(scan),
            PhysicalPlan::TableReader(reader) => {
                if let Some(table_plan) = reader.table_plan.as_deref() {
                    self.generate_runtime_filter(table_plan);
                }
            }
            _ => {}
        }
        for child in plan.children() {
            self.generate_runtime_filter(child);
        }
    }

    /// Go `generateRuntimeFilterInterval`.
    fn generate_runtime_filter_interval(&mut self, plan: &'a PhysicalPlan, join: &PhysicalHashJoin) {
        // precondition: the storage type of hash join must be TiFlash
        if join.store_tp != StoreType::TiFlash || !match_rf_join_type(join) {
            return;
        }
        let right_is_build_side = join.right_is_build_side();
        for eq_predicate in &join.equal_conditions {
            if !match_eq_predicate(eq_predicate, right_is_build_side) {
                continue;
            }
            // Go `NewRuntimeFilter`.
            let Some((l, r)) = extract_columns_from_col_op_col(eq_predicate) else {
                continue;
            };
            let (src, target) = if right_is_build_side { (r, l) } else { (l, r) };
            for rf_type in self.rf_types {
                let id = self.filters.len();
                self.filters.push((
                    RuntimeFilter {
                        id: id as i32,
                        src_expr_list: vec![src.clone()],
                        target_expr_list: Vec::new(),
                        rf_type: *rf_type,
                        rf_mode: RuntimeFilterMode::Off,
                        build_node_id: plan.base().base.id(),
                        target_node_id: 0,
                    },
                    plan,
                ));
                self.column_unique_id_to_rf.entry(target.unique_id).or_default().push(id);
            }
        }
    }

    /// Go `assignRuntimeFilter`.
    fn assign_runtime_filter(&mut self, scan: &PhysicalTableScan) {
        let Some(schema) = scan.base.base.schema() else {
            return;
        };
        let scan_id = scan.base.base.id();
        for column in &schema.columns {
            let Some(filters) = self.column_unique_id_to_rf.get(&column.unique_id) else {
                continue;
            };
            for id in filters {
                let (filter, build_node) = &mut self.filters[*id];
                // Go `calculateRFMode`; "todo support global RF".
                if !belongs_to_same_fragment(build_node, scan_id) {
                    continue;
                }
                filter.rf_mode = RuntimeFilterMode::Local;
                // Go `RuntimeFilter.Assign`.
                filter.target_node_id = scan_id;
                filter.target_expr_list.push(column.clone());
                self.assigned.entry(filter.build_node_id).or_default().push(*id);
                self.assigned.entry(scan_id).or_default().push(*id);
            }
        }
    }
}

/// Go `matchRFJoinType`: rows of the probe side that match nothing must not
/// reach the result.
fn match_rf_join_type(join: &PhysicalHashJoin) -> bool {
    if join.join_type == LogicalJoinType::FullOuter {
        return false;
    }
    if join.right_is_build_side() {
        !matches!(
            join.join_type,
            LogicalJoinType::LeftOuter
                | LogicalJoinType::AntiSemi
                | LogicalJoinType::LeftOuterSemi
                | LogicalJoinType::AntiLeftOuterSemi
        )
    } else {
        join.join_type != LogicalJoinType::RightOuter
    }
}

/// Go `matchEQPredicate`.
fn match_eq_predicate(eq_predicate: &SharedScalarFunction, right_is_build_side: bool) -> bool {
    // exclude null safe equal predicate
    if eq_predicate.func_name.lowercase() == "nulleq" {
        return false;
    }
    let Some((l, r)) = extract_columns_from_col_op_col(eq_predicate) else {
        return false;
    };
    let (target, src) = if right_is_build_side { (l, r) } else { (r, l) };
    // match target column
    // condition1: the target column must be real column
    // condition2: the target column has not undergone any transformation
    if target.is_hidden || target.orig_name.is_empty() {
        return false;
    }
    // match data type
    src.get_static_type().is_some_and(|src_type| {
        !matches!(
            src_type.code(),
            FieldTypeCode::Json
                | FieldTypeCode::Blob
                | FieldTypeCode::LongBlob
                | FieldTypeCode::MediumBlob
                | FieldTypeCode::TinyBlob
        ) && !src_type.is_hybrid()
            && !src_type.is_array()
    })
}

/// Go `belongsToSameFragment`.
fn belongs_to_same_fragment(current: &PhysicalPlan, target_node_id: i32) -> bool {
    match current {
        // terminal traversal
        PhysicalPlan::ExchangeReceiver(_) => false,
        PhysicalPlan::TableScan(scan) => scan.base.base.id() == target_node_id,
        _ => current.children().iter().any(|child| belongs_to_same_fragment(child, target_node_id)),
    }
}

fn set_runtime_filter_lists(plan: &mut PhysicalPlan, filters: &[RuntimeFilter], assigned: &HashMap<i32, Vec<usize>>) {
    let list = |id: i32| {
        assigned.get(&id).map(|ids| ids.iter().map(|id| filters[*id].clone()).collect::<Vec<_>>()).unwrap_or_default()
    };
    match plan {
        PhysicalPlan::HashJoin(join) => join.runtime_filter_list = list(join.base.base.id()),
        PhysicalPlan::TableScan(scan) => scan.runtime_filter_list = list(scan.base.base.id()),
        PhysicalPlan::TableReader(reader) => {
            if let Some(table_plan) = reader.table_plan.as_deref_mut() {
                set_runtime_filter_lists(table_plan, filters, assigned);
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        set_runtime_filter_lists(child, filters, assigned);
    }
}

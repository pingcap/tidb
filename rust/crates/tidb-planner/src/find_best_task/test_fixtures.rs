// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Data sources of the physical search's unit tests.

use tidb_planner_core_operator_logicalop::{DataSource, LogicalPlan};

/// The source as logical optimization hands it to the physical search: Go
/// `DeriveStats` has filled its access paths. The statistics a test set on
/// the source stay, and stand for the table's when it gave none. A source
/// changed after an earlier derivation is derived afresh.
pub(crate) fn derive_paths(source: DataSource) -> DataSource {
    derive_paths_in(source, &tidb_exprctx::NoColumns)
}

/// [`derive_paths`] under a statement's evaluation context, which holds its
/// parameter values.
pub(crate) fn derive_paths_in(mut source: DataSource, eval_context: &dyn tidb_exprctx::Columns) -> DataSource {
    if source.table_stats.is_none() {
        source.table_stats = source.base.base.stats_shared().cloned();
    }
    if source.all_conds.is_empty() {
        source.all_conds = source.pushed_down_conds.clone();
    }
    source.possible_access_paths = None;
    for path in &mut source.all_possible_access_paths {
        path.is_single_scan = None;
    }
    let mut plan = LogicalPlan::DataSource(Box::new(source));
    let allocator = tidb_planner_core_base::PlanIdAllocator::new();
    let mut context = crate::rule::rule_tests::test_context(&allocator);
    context.eval_context = eval_context;
    plan.recursive_derive_stats_with_context(&[], &context)
        .expect("the source's paths are derived");
    let LogicalPlan::DataSource(source) = plan else {
        unreachable!("derivation keeps the operator")
    };
    *source
}

/// [`derive_paths`] as a plan node.
pub(crate) fn derived_source(mut source: DataSource) -> LogicalPlan {
    source.table_info.get_or_insert_with(tidb_model::GoShared::default);
    LogicalPlan::DataSource(Box::new(derive_paths(source)))
}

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

//! The rule context these rules' tests run under. Core's own hooks are not
//! reachable from this crate; a test that needs them lives in the planner.

use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_core_operator_logicalop::plan_context::RuleContext;
pub(crate) use tidb_planner_core_operator_logicalop::test_support::TEST_BUILDER;

pub(crate) fn test_context(allocator: &PlanIdAllocator) -> RuleContext<'_> {
    RuleContext {
        predicate_simplifier: &crate::rule_predicate_simplification::RulePredicateSimplifier,
        ..tidb_planner_core_operator_logicalop::test_support::test_context(allocator)
    }
}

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

//! The candidates each operator enumerates (Go
//! `pkg/planner/core/exhaust_physical_plans.go` and the `ExhaustPhysicalPlans4*`
//! of `operator/physicalop`), seen in the plans, plan IDs and warnings Go gives
//! hinted statements (`testdata/plan_enumeration_go.txt`).

use super::sql_kit::*;

go_answers! { "plan_enumeration_go.txt":
    aggregate_candidates,
    anti_join_candidates,
    applies,
    full_join_candidates,
    inner_join_candidates,
    joins_without_a_key_or_a_common_order,
    left_join_candidates,
    left_outer_semi_join_candidates,
    null_aware_anti_join_candidates,
    operators_tiflash_does_not_run,
    other_operators,
    right_join_candidates,
    semi_join_candidates,
    tiflash_aggregate_hints,
    tiflash_aggregates_below_an_exchange,
    tiflash_join_candidates,
}

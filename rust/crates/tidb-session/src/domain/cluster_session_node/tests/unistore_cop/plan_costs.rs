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

//! What each operator costs (Go `pkg/planner/core/plan_cost_ver2.go` and
//! `plan_cost_ver1.go`), seen in the costs and formulas of Go's `EXPLAIN
//! FORMAT='cost_trace'` and `'verbose'` (`testdata/plan_costs_go.txt`).

use super::sql_kit::*;

go_answers! { "plan_costs_go.txt":
    aggregate_costs,
    columnar_index_costs,
    costs_of_analyzed_tables,
    costs_under_session_settings,
    join_costs,
    numbers_past_a_million,
    /// Go `TestOptimizerCostFactorHints` (`pkg/planner/core/casetest/hint`).
    optimizer_cost_factor_hints,
    order_costs,
    scan_costs,
    tiflash_costs,
    tiflash_preferred_on_the_inner_side,
    version_1_costs,
}

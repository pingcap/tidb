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

//! The hints Go generates for a plan (`GenHintsFromPhysicalPlan`), recorded
//! from Go into `testdata/fix_a64_go.txt`: an Apply is no `PhysicalJoin`, so
//! it neither starts nor extends the join group of a `LEADING` hint.

use super::sql_kit::*;

go_answers! {
    "fix_a64_go.txt":
    hints_of_a_plan_with_an_apply,
}

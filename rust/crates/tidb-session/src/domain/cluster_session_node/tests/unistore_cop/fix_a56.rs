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

//! The variables and fix controls Go's optimizer records for `EXPLAIN
//! FORMAT='vars'`, against the answers a Go TiDB recorded in
//! `testdata/fix_a56_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a56_go.txt":
    explain_format_vars_lists_every_variable_the_optimizer_asks,
    explain_format_vars_of_partitioned_and_prefix_indexes,
    explain_format_vars_of_tiflash_plans,
}

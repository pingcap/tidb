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

//! Statements about joins, aggregates and sorts whose answers differed from Go's
//! (`testdata/fix_a07_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a07_go.txt":
    range_frame_parameter_in_prepare,
    range_frame_offset_above_int64,
    recursive_cte_null_typed_column,
    recursive_cte_null_typed_column_consumers,
    table_constraints_lists_checks,
}

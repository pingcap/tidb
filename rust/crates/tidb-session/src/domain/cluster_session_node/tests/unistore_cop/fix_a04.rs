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

//! Constant pushdown and folding, ranges and the expression rewriter's
//! checks, against Go's answers (`testdata/fix_a04_go.txt`, each section run
//! on Go master).

use super::sql_kit::*;

go_answers! { "fix_a04_go.txt":
    group_concat_binary_literal,
    constant_pushdown,
    ilike_null,
    view_column_types,
    only_full_group_by,
    index_scan_two_ranges,
    like_binary_pattern,
    mask_coercibility,
    fold_last_insert_id,
    plan_cache_time_functions,
    sequence_names,
    member_of_row,
    create_table_check_order,
    quoted_values_function,
    old_row_generated_error,
}

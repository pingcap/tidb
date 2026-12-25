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

//! Statements about the plan builder whose answers differed from Go's
//! (`testdata/fix_a01_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a01_go.txt":
    window_range_parameter,
    split_view_and_sequence,
    update_derived_table_warnings,
    on_duplicate_qualified_and_bare,
    point_key_shapes,
    point_key_conversion_warnings,
    update_planned_as_dual,
    index_join_hint_conflicts,
    execute_after_view_base_rename,
    prepare_tiflash_text,
    virtual_column_overflow_of_old_row,
    hidden_using_column,
}

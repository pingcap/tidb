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

//! What Go's one `UpdateExec` and one `DeleteExec` answer and count
//! (`testdata/fix_a33_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a33_go.txt":
    /// Go resolves `SET g = DEFAULT` to no value, not to no assignment: the
    /// row is matched.
    a_generated_columns_own_default_matches_its_rows,
    /// Go enters a row into `updatedRowKeys` only when its write went through.
    a_row_ignore_skipped_is_matched_again,
    aliases_of_one_table_see_each_others_updates,
    a_join_updates_a_partitioned_heap_table,
    /// Go `buildUpdateLists`: an expression index's column has no name to SET.
    an_update_names_no_hidden_column,
    a_delete_removes_each_joined_row_once,
}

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

//! The record writers, and a written `_tidb_rowid`, against the answers a Go
//! TiDB recorded in `testdata/fix_a51_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a51_go.txt":
    a_listed_row_id_moves_the_counter_at_once,
    a_null_row_id_takes_the_next_one_beside_written_ones,
    a_listed_row_id_in_a_partitioned_table,
    a_refused_row_has_taken_its_row_id,
    a_key_changed_only_in_letter_case_is_written_again,
}

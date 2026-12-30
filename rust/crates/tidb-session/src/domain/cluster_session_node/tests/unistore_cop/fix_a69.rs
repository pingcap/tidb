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

//! The row an INSERT builds holds a table's hidden columns too, where the
//! table has them, recorded from Go into `testdata/fix_a69_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a69_go.txt":
    a_hidden_column_in_an_insert,
    a_column_after_an_expression_index,
    an_array_index_before_a_column,
    a_row_id_beside_a_hidden_column,
}

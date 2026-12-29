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

//! The order in which a SELECT resolves its names, which decides the error of
//! a statement with several. Go's answers are in `testdata/fix_a52_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a52_go.txt":
    the_window_functions_resolve_before_having_and_order_by,
    the_lock_clause_names_its_tables_before_the_other_clauses,
}

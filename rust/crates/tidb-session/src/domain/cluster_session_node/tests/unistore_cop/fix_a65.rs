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

//! A hidden column (the one behind an expression index) is unknown to every
//! clause of a query, recorded from Go into `testdata/fix_a65_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a65_go.txt":
    a_hidden_column_is_unknown_in_every_clause,
    a_hidden_column_is_found_and_then_refused,
}

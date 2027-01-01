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

//! What a column or an array cast inside a function is refused with, recorded
//! from Go into `testdata/fix_a92_go.txt`: the same as outside of one (1250
//! for a table named in a UNION ALL's ORDER BY).

use super::sql_kit::go_answers;

go_answers! { "fix_a92_go.txt":
    functions_keep_the_clauses_own_error,
}

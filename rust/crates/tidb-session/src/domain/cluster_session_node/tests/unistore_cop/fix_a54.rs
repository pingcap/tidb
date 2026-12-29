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

//! `EXPLAIN EXPLORE` plans on a session of the domain's pool, as Go does:
//! without the SQL mode of the global tier, and without a transaction to
//! read a table in. The answers are Go's, recorded in
//! `testdata/fix_a54_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a54_go.txt":
    explain_explore_plans_as_a_system_session,
    explain_explore_reads_no_table,
}

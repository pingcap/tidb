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

//! `buildUpdate`, `buildDelete` and their point plans: the targets they
//! refuse, the plan ids after a fast plan that failed, the reads they lock
//! and the foreign keys they trigger (`testdata/fix_a45_go.txt`, run on Go
//! master).

use super::sql_kit::*;

go_answers! { "fix_a45_go.txt":
    a_write_refuses_a_target_it_cannot_change,
    a_write_that_misses_the_point_plan_numbers_its_plan_from_the_start,
    a_multi_table_write_locks_the_rows_it_writes,
    the_foreign_keys_of_a_write_follow_the_tables_it_writes,
    the_ctes_of_a_write_are_not_inlined,
    only_a_querys_own_plan_pushes_predicates_into_its_ctes,
}

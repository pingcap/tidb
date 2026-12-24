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

//! Prepared statements, their parameters and plans, `SET_VAR` hints and stale
//! reads, against Go's answers (`testdata/prepared_answers_go.txt`, each
//! section run on Go master).

use super::sql_kit::*;

go_answers! { "prepared_answers_go.txt":
    parameters_as_positions,
    set_var_time_zone_and_charset,
    default_collation_and_sql_mode_hints,
    sql_mode_hints_of_writes,
    sql_mode_hints_of_writes_after_a_mode,
    statements_that_prepare,
    explain_plan_cache_reasons,
    plan_cache_admission_and_key,
    read_time_variables,
    incorrect_time_texts,
    limits_with_parameters,
    prepare_builds_the_plan,
    refused_variable_values,
    a_prepared_statement_keeps_its_database,
    a_stale_read_and_locks,
    a_stale_read_without_autocommit,
    a_stale_read_inside_set,
    as_of_inside_set_and_writes,
    a_kept_stale_transaction,
    as_of_values,
    the_limit_grammar,
    prepare_refuses_what_does_not_plan,
}

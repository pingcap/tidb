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

//! Statements that stopped the statement's connection or the whole server,
//! against Go's answers (`testdata/server_answers_go.txt`, each section run on
//! Go master).

use super::sql_kit::*;

go_answers! { "server_answers_go.txt":
    bad_default_of_an_old_row,
    character_2cea1,
    expression_default_of_null,
    hex_float_variables,
    huge_composite_intervals,
    markers_outside_prepare,
    masked_enum_and_set,
    partial_index_column_moves,
    unix_timestamp_as_double,
    vector_added_not_null,
    window_inside_aggregate,
    year_defaults,
    /// The mock store answers a pushed-down expression's own error, wherever
    /// the expression is.
    pushed_expression_errors,
}

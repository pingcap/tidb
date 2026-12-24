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

//! Expressions over stored rows against Go's answers
//! (`testdata/expression_answers_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "expression_answers_go.txt":
    add_sub_time_row,
    binary_as_char,
    binary_bytes,
    binary_text_functions,
    decimal_digits,
    decimal_products,
    duration_text,
    interval_amounts,
    invalid_time_values,
    json_between_valid,
    json_numbers,
    lock_functions,
    masked_messages,
    masked_messages_of_aggregates,
    masked_messages_of_writes,
    numbers_as_datetimes,
    percentile_constants,
    prepare_as_of,
    regexp_escapes,
    row_numbers,
    seconds_round_up,
    set_var_literal,
    show_create_columns,
    str_to_date_forms,
    time_of_big_numbers,
    timestampadd_forms,
    utf8mb4_hex,
    wrong_clock_values,
}

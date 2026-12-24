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
    /// DATE_ADD of a zero month or day: the row body of the string signature
    /// has its own check, the others fail in `GoTime`.
    zero_month_arithmetic,
}

/// Go recovers a panic in `optimizeNoCache` and in `exec.Next`, and the
/// connection goes on. `decodeBinaryPlan` panics in both on a plan without a
/// main operator (Go's text: `runtime error: invalid memory address or nil
/// pointer dereference`).
#[test]
fn a_panic_is_the_statements_error() {
    let (stack, _users) = super::cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table z(a varchar(200))", "insert into z values('AA==')", "begin", "insert into z values('x')"]);
    for sql in [
        "select tidb_decode_binary_plan('AA==')",
        "select tidb_decode_binary_plan(a) from z",
        "explain select tidb_decode_binary_plan('AA==')",
        "prepare s from \"select tidb_decode_binary_plan('AA==')\"",
        "set @x = tidb_decode_binary_plan('AA==')",
        "do tidb_decode_binary_plan('AA==')",
        "update z set a = tidb_decode_binary_plan(a)",
        "delete from z where a = tidb_decode_binary_plan(a)",
        "insert into z values(tidb_decode_binary_plan('AA=='))",
        "insert into z select tidb_decode_binary_plan(a) from z",
        "insert into z values('y'), (tidb_decode_binary_plan(concat('AA', '==')))",
        "replace into z values(tidb_decode_binary_plan('AA=='))",
        "create view v as select tidb_decode_binary_plan('AA==')",
    ] {
        assert_eq!(answer(&mut tk, sql), "ERR 1105 binary plan has no main operator", "{sql}");
    }
    exec_all(&mut tk, &["commit"]);
    assert_eq!(answer(&mut tk, "select * from z order by a"), "AA==;x");
}

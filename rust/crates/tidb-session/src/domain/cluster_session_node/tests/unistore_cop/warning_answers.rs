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

//! Warnings, constant scales and point keys of a statement, on Go master
//! (`testdata/warning_answers_go.txt`).

use super::sql_kit::*;
use super::*;

go_answers! { "warning_answers_go.txt":
    execute_of_ddl_and_utility_statements_warns,
    names_folds_and_system_tables,
    constant_scale_in_update,
    constant_scale_in_insert_and_set,
    on_duplicate_key_names,
    each_node_folds_once,
    batch_point_keys_with_null_and_duplicates,
    prepared_batch_point_keys,
    a_missing_table_is_the_only_complaint_of_prepare,
}

/// The EXECUTE that plans the statement keeps what its folds warn, as the one
/// that finds the plan in the cache does. (Go repeats the warning for each
/// time it evaluates the constant.)
#[test]
fn the_execute_that_plans_warns() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(&mut tk, &[
        "create table h1(a int)",
        "insert into h1 values(1),(2)",
        "set @z=0, @s='1x'",
        "prepare d from 'select 1/? from h1'",
        "prepare c from 'select a+cast(? as signed) from h1'",
    ]);
    for (execute, text) in [
        ("execute d using @z", "Division by 0"),
        ("execute c using @s", "Truncated incorrect INTEGER value: '1x'"),
    ] {
        for run in 0..2 {
            answer(&mut tk, execute);
            let warnings = answer(&mut tk, "show warnings");
            assert!(warnings.contains(text), "{execute}, run {run}: {warnings}");
        }
    }
}

/// Writes of a system table on a server with accounts, where the privilege
/// check answers before the write is built.
#[test]
fn a_system_table_refuses_writes() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 912);
    exec_all(&mut tk, &["create table n1(a int)"]);
    for (sql, refusal) in [
        ("update n1, information_schema.tables t set n1.a=1, t.table_name='x'", "ERR 8121 privilege check for 'Update' fail"),
        ("update information_schema.tables set table_name='x'", "ERR 8121 privilege check for 'UPDATE' fail"),
        ("delete from information_schema.tables", "ERR 1142 DELETE command denied to user 'root'@'%' for table 'tables'"),
        ("insert into information_schema.tables(table_name) values('x')", "ERR 1142 INSERT command denied to user 'root'@'%' for table 'tables'"),
    ] {
        assert_eq!(answer(&mut tk, sql), refusal, "{sql}");
    }
}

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

//! What an INSERT, REPLACE or LOAD DATA does with the values a statement does
//! not write as they are: defaults, auto ids, rows no partition takes
//! (`testdata/fix_a17_go.txt`, each section run on Go master).

use super::sql_kit::{answer, exec_all, go_answers, q, session, OptimisticAutoCommit};
use super::*;

go_answers! { "fix_a17_go.txt":
    /// Go `getKeysNeedCheck` routes every row of the batch before the first
    /// one is written.
    the_rows_of_a_batch_are_checked_for_their_partitions_first,
    /// Go `replaceRow`, `batchCheckAndInsert` and `batchUpdateDupRows` over a
    /// record key, unique keys and a prefix key.
    a_replaced_rows_duplicates_are_all_removed,
    /// Go `evalRow` completes the warnings of a value's evaluation with those
    /// of its cast.
    an_evaluation_warning_of_a_listed_value_names_its_column,
    /// Go `fillRow` hands a generated column's cast error to `handleErr`.
    a_generated_columns_cast_error_is_ignored_with_its_row,
    /// Go `getColDefaultValue` keeps a constant default for the rows of a
    /// VALUES list, also when a value names a column.
    a_default_evaluated_for_every_row_warns_once,
    /// Go allocates a row's id before it checks its NULLs.
    a_failed_insert_select_consumes_its_auto_ids,
    /// Go `adjustAutoIncrementDatum`: a zero of any type stays under
    /// `NO_AUTO_VALUE_ON_ZERO`.
    a_float_auto_increment_keeps_an_explicit_zero,
    /// Go `fastEvalRow` hands an evaluation error to `handleErr`; `evalRow`
    /// does not.
    a_deferred_constants_error_belongs_to_its_column,
    /// Go `getKeysNeedCheck` and `partitionedTableAddRecord` under IGNORE.
    a_partition_a_row_does_not_match_is_warned_about_once,
    /// Go `adjustImplicitRowID`.
    a_written_row_id_is_checked_as_in_go,
}

/// `answer` of a LOAD DATA LOCAL whose client sends `data`.
fn load(tk: &mut Session, sql: &str, data: &str) -> String {
    let answered = answer(tk, sql);
    assert_eq!(answered, "", "{sql}");
    match tk.node_conn().finish_local_infile(Arc::new(data.as_bytes().to_vec())) {
        Ok(()) => String::new(),
        Err(error) => format!("ERR {} {}", error.code, error.message),
    }
}

/// Go `fillRow` in LOAD DATA (recorded on a live Go server): a NULL a
/// generated column may not hold is reported with the file's row, an error of
/// a restrictive load through `completeLoadErr`.
#[test]
fn a_generated_column_of_a_loaded_row_is_reported_as_in_go() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(&mut tk, &[
        "use test",
        "create table g1(a int, b int as (if(a>1,null,a)) stored not null, c varchar(2) as (concat(a,'xyz')) virtual)",
        "create table g2(a int, c varchar(2) as (concat(a,'xyz')) stored)",
    ]);
    let warned = "Warning|1406|Data too long for column 'c' at row 1;\
                  Warning|1263|Column set to default value; NULL supplied to NOT NULL column 'b' at row 2;\
                  Warning|1406|Data too long for column 'c' at row 1;\
                  Warning|1263|Column set to default value; NULL supplied to NOT NULL column 'b' at row 3";
    let refused = "ERR 1265 Data truncated for column 'c' at row 0";
    for (mode, replaced) in [("default", refused), ("''", "")] {
        exec_all(&mut tk, &[&format!("set sql_mode = {mode}")]);
        for (option, expected) in [("", ""), ("ignore", ""), ("replace", replaced)] {
            exec_all(&mut tk, &["truncate g1"]);
            let sql = format!("load data local infile '/x' {option} into table g1 (a)");
            assert_eq!(load(&mut tk, &sql, "1\n2\n\\N\n"), expected, "{mode} {sql}");
            let (warnings, stored) = match expected {
                "" => (warned.to_owned(), "1|1|1x;2|0|2x;NULL|0|NULL"),
                _ => (refused.replace("ERR 1265 ", "Error|1265|"), ""),
            };
            assert_eq!(answer(&mut tk, "show warnings"), warnings, "{mode} {sql}");
            assert_eq!(answer(&mut tk, "select * from g1"), stored, "{mode} {sql}");
        }
    }
    exec_all(&mut tk, &["set sql_mode = default"]);
    assert_eq!(load(&mut tk, "load data local infile '/x' replace into table g2 (a)", "1\n"), refused);
}

/// A LOAD DATA that fails has taken the auto ids of the rows it read (recorded
/// on a live Go server).
#[test]
fn a_failed_load_consumes_its_auto_ids() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 912);
    exec_all(&mut tk, &["use test", "create table ai(a int primary key auto_increment, b int not null)"]);
    let failed = load(&mut tk, "load data local infile '/x' replace into table ai (b)", "1\n2\nabc\n5\n");
    assert_eq!(failed, "ERR 1292 Truncated incorrect DOUBLE value: 'abc'");
    exec_all(&mut tk, &["insert into ai(b) values (99)"]);
    assert_eq!(answer(&mut tk, "select * from ai"), "3|99");
}

/// The ids a replayed autocommit INSERT takes, asked of Go with
/// `mockCommitError8942` set to `1*return(true)`: a row without a value takes
/// the next id of the failed attempt, and the rows after it the ones that
/// follow, whatever they hold; a leading explicit id takes none.
#[test]
fn a_replayed_insert_takes_the_failed_attempts_ids() {
    let (stack, _users) = cop_backed_stack();
    let _optimistic = OptimisticAutoCommit::new();
    let mut tk = session(&stack, 913);
    exec_all(&mut tk, &["use test", "set tidb_txn_mode = optimistic"]);
    let duplicate = |id: u8| format!("ERR 1062 Duplicate entry '{id}' for key 't.PRIMARY'");
    let cases = [
        ("insert into t(a,b) values (null,1),(9,2),(null,3)", "", "1|1;9|2;10|3", "1", "11"),
        ("insert into t(a,b) values (9,1),(null,2),(null,3)", &*duplicate(9), "", "10", "12"),
        ("insert into t(a,b) values (null,1),(null,2),(9,3),(null,4),(null,5)", "", "1|1;2|2;9|3;10|4;11|5", "1", "12"),
        ("insert into t(a,b) values (null,1),(9,2),(10,3),(null,4)", "", "1|1;9|2;10|3;11|4", "1", "12"),
        ("insert into t(a,b) values (5,1),(null,2),(9,3),(null,4)", &*duplicate(5), "", "6", "11"),
        ("insert into t(b) select b from (select 1 as b union all select 2) u order by b", "", "1|1;2|2", "1", "3"),
        ("insert into t(a,b) select a, b from (select null as a, 1 as b union all select 9, 2 union all select null, 3) u order by b", "", "1|1;9|2;10|3", "1", "11"),
        ("insert into t(a,b) values (9,1),(null,2),(null,3) on duplicate key update b=b+100", "", "9|101;10|3", "10", "12"),
        ("replace into t(a,b) values (null,1),(9,2),(null,3)", "", "1|1;9|2;10|3", "1", "11"),
        ("insert into t(b) values (1)", "", "1|1", "1", "2"),
        ("insert ignore into t(a,b) values (5,1),(null,2),(9,3),(null,4)", "", "5|1;6|3;9|4", "6", "11"),
    ];
    for case in 0..cases.len() {
        exec_all(&mut tk, &[&format!("create database d{case}"), &format!("create table d{case}.t(a int primary key auto_increment, b int)")]);
    }
    // The failpoint fails the next commit of the process, which must not be
    // the one that delivers a DDL event.
    super::materialized_view::log_purge::wait_ddl_notifier_drained(&mut tk);
    for (case, (sql, failed, stored, last_insert_id, next)) in cases.into_iter().enumerate() {
        exec_all(&mut tk, &[&format!("use d{case}")]);
        let fails = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/session/mockCommitError8942", "1*return(true)");
        assert_eq!(answer(&mut tk, sql), failed, "{sql}");
        drop(fails);
        assert_eq!(answer(&mut tk, "select * from t order by a"), stored, "{sql}");
        assert_eq!(answer(&mut tk, "select last_insert_id()"), last_insert_id, "{sql}");
        exec_all(&mut tk, &["insert into t(b) values (99)"]);
        assert_eq!(q(&mut tk, "select a from t where b = 99"), [[next]], "{sql}");
    }
}

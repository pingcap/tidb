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

//! Statements about sessions and the protocol whose answers differed from Go's
//! (`testdata/fix_a13_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a13_go.txt":
    hints_of_every_branch,
    set_var_restores_with_its_warnings,
    isolation_levels,
    percentages_and_sizes,
    as_of_with_cte,
    stale_reads_of_temporary_tables,
    snapshot_and_staleness,
    flush_tables_names,
    session_states_syntax,
    nontransactional_floats_and_bulk,
    init_connect_values,
    global_foreign_key_checks_reach_the_session,
    a_minimum_below_the_range,
    not_a_percentage,
}

/// Go `session.EncodeSessionStates` refuses a session `InTxn`, whose status
/// flag a statement that needs no transaction leaves clear.
#[test]
fn autocommit_off_alone_does_not_stop_a_migration() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1341);
    exec_all(&mut tk, &["create table m (a int primary key)", "set autocommit = 0"]);
    assert_eq!(q(&mut tk, "select 1"), [["1"]]);
    let states = answer(&mut tk, "show session_states");
    assert!(!states.contains("cannot migrate"), "{states}");
    exec_all(&mut tk, &["insert into m values (1)"]);
    let states = answer(&mut tk, "show session_states");
    assert!(states.contains("session has an active transaction"), "{states}");
}

/// Go `session.retry` pins the schema of its own attempt: a statement whose
/// table another session changed is planned again once and commits.
#[test]
fn a_statement_replayed_after_a_schema_change_commits() {
    // NextGen refuses to turn the metadata lock off.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    for (ddl, expected) in [
        ("alter table r1 add column c int default 4", "1|1|4;5|0|4"),
        ("truncate table r1", "5|0"),
    ] {
        let (stack, _users) = cop_backed_stack();
        let mut tk = session(&stack, 1342);
        exec_all(
            &mut tk,
            &["set global tidb_enable_metadata_lock = off", "create table r1 (id int primary key, b int)", "insert into r1 values (1, 1)"],
        );
        let mut writer = session(&stack, 1343);
        let writing = std::thread::spawn(move || answer(&mut writer, "insert into r1(id, b) values (5, sleep(1.5))"));
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(400));
        exec_all(&mut tk, &[ddl]);
        assert_eq!(writing.join().expect("the insert ends"), "", "{ddl}");
        assert_eq!(answer(&mut tk, "select * from r1"), expected, "{ddl}");
    }
}

/// Go's new session takes `ForeignKeyChecks` from the global value.
#[test]
fn a_new_session_starts_with_the_global_foreign_key_checks() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1344);
    exec_all(
        &mut tk,
        &["create table p (a int primary key)", "create table c (a int, foreign key (a) references p(a))", "set global foreign_key_checks = 0"],
    );
    let mut other = session(&stack, 1345);
    assert_eq!(answer(&mut other, "insert into c values (1)"), "");
    exec_all(&mut other, &["set foreign_key_checks = 1"]);
    let refused = answer(&mut other, "insert into c values (2)");
    assert!(refused.starts_with("ERR 1452"), "{refused}");
}

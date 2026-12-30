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

//! Go `SetOptionsBeforeCommit`: a commit without metadata locks checks the
//! schema of every table its transaction wrote or locked rows of
//! (`TxnCtx.TableDeltaMap`).

use super::sql_kit::{exec_all, exec_to_err, q, session};
use super::*;

/// The answers are Go's: `begin; <statement>; [insert into o ...]`, then
/// another session's `ALTER TABLE t ADD COLUMN`, then `commit`.
#[test]
fn a_commit_checks_the_schema_of_the_tables_it_only_locked() {
    // NextGen refuses to turn metadata locks off.
    if tidb_config_kerneltype::is_next_gen() || crate::domain::isolate_process_globals() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2278);
    let mut ddl = session(&stack, 2279);
    exec_all(&mut ddl, &["use test", "set global tidb_enable_metadata_lock = 0"]);
    exec_all(&mut tk, &["use test", "create table o (id int primary key auto_increment, v int)"]);
    let mut table = 0;
    for (statement, optimistic, pessimistic) in [
        ("select * from t where id = 1", 0, 0),
        ("select * from t where id = 1 for update", 8028, 8028),
        ("select * from t where id in (1, 2) for update", 8028, 8028),
        ("select * from t where v > 0 for update", 8028, 8028),
        ("select * from t where id = 99 for update", 8028, 8028),
        ("update t set v = v where id = 1", 0, 8028),
        ("update t set v = 50 where id = 1", 8028, 8028),
        ("delete from t where id = 99", 0, 8028),
        ("insert ignore into t values (1, 1)", 0, 0),
        ("insert into t values (7, 7)", 8028, 8028),
    ] {
        for (begin, expected) in [("begin optimistic", optimistic), ("begin pessimistic", pessimistic)] {
            for writes_another in [false, true] {
                table += 1;
                let name = format!("t{table}");
                q(&mut tk, &format!("create table {name} (id int primary key, v int)"));
                q(&mut tk, &format!("insert into {name} values (1, 10), (2, 20)"));
                q(&mut tk, begin);
                q(&mut tk, &statement.replace(" t ", &format!(" {name} ")));
                if writes_another {
                    q(&mut tk, "insert into o (v) values (1)");
                }
                q(&mut ddl, &format!("alter table {name} add column c int"));
                let code = exec_to_err(&mut tk, "commit").map_or(0, |failure| failure.code);
                assert_eq!(code, expected, "{begin}; {statement}; another table: {writes_another}");
            }
        }
    }
}

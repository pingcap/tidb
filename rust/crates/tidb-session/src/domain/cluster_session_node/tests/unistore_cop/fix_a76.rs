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
//! A locking subquery that a statement's build evaluates.

use super::sql_kit::{exec_all, exec_to_err, q, session};
use super::*;

/// Go `EvalSubqueryFirstRow` builds the subquery with `inSelectLockStmt`: it
/// reads and locks at the for-update timestamp, whatever statement holds it.
/// The values and locks are Go master's.
#[test]
fn a_locking_subquery_reads_and_locks_the_latest_row_while_a_statement_is_built() {
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 2263);
    let mut other = session(&stack, 2264);
    exec_all(&mut tk, &["create table t(a int primary key,b int)"]);
    // The statement before leaves its timestamp to nobody: under READ-COMMITTED
    // any statement's, under REPEATABLE-READ a point get's, which kept it.
    for (isolation, before) in [
        ("REPEATABLE-READ", "select 1 from t"),
        ("REPEATABLE-READ", "select 1 from t where a=1"),
        ("READ-COMMITTED", "select 1 from t"),
    ] {
        exec_all(&mut tk, &[&format!("set tx_isolation='{isolation}'")]);
        for (sql, value, locks) in [
            ("set @v=(select b from t where a=1 for update)", "11", true),
            ("set @v=(select max(b) from t for update)", "12", false),
            ("do (select b from t where a=1 for update)", "NULL", true),
            ("explain select (select b from t where a=1 for update)", "NULL", true),
            ("prepare s from 'select (select b from t where a=1 for update)'", "NULL", true),
            ("prepare s from 'select (select max(b) from t for update)'", "NULL", false),
            ("BINARY select (select b from t where a=1 for update)", "NULL", true),
        ] {
            exec_all(&mut other, &["delete from t", "insert into t values(1,1),(2,2)"]);
            exec_all(&mut tk, &["set @v=null", "begin pessimistic", before]);
            exec_all(&mut other, &["update t set b=b+10"]);
            match sql.strip_prefix("BINARY ") {
                Some(sql) => drop(tk.node_conn().prepare_general(sql).unwrap()),
                None => exec_all(&mut tk, &[sql]),
            }
            assert_eq!(q(&mut tk, "select @v"), [[value]], "{isolation}: {before}; {sql}");
            exec_all(&mut other, &["begin pessimistic"]);
            let refused = exec_to_err(&mut other, "select * from t where a=1 for update nowait");
            assert_eq!(refused.is_some(), locks, "{isolation}: {before}; {sql}");
            exec_all(&mut other, &["rollback"]);
            exec_all(&mut tk, &["rollback"]);
        }
    }
}

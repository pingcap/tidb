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

//! BEGIN, COMMIT, ROLLBACK and the savepoints on the one execute path, against
//! the answers a Go TiDB recorded in `testdata/fix_a48_go.txt`.

use super::sql_kit::*;
use crate::Session;

go_answers! {
    "fix_a48_go.txt":
    transaction_statements_are_recorded_in_the_transaction,
    the_row_count_after_a_transaction_statement,
    a_prepared_transaction_statement,
    a_transaction_statement_in_a_stale_read,
}

/// Go `GetPlanFromPlanCache` warns at every EXECUTE of a statement it cannot
/// cache; the answers are `ExecutePreparedStmt`'s.
#[test]
fn a_binary_execute_of_a_transaction_statement_warns() {
    let (stack, _users) = super::cop_backed_stack();
    let mut tk = session(&stack, 1);
    let warning = "Warning|1105|skip prepared plan-cache: not a SELECT/UPDATE/INSERT/DELETE/SET statement";
    let cases = [("begin", true), ("savepoint s1", true), ("rollback to s1", true), ("commit", false)];
    let prepared = cases.map(|(sql, _)| {
        let statement = tk.node_conn().prepare_general(sql).expect(sql);
        assert_eq!(rows(&mut tk), [warning], "prepare {sql}");
        statement
    });
    for ((sql, in_txn), statement) in cases.iter().zip(&prepared) {
        tk.node_conn().execute_prepared_output(statement, &[]).map(drop).expect(sql);
        assert_eq!(tk.in_transaction(), *in_txn, "{sql}");
        assert_eq!(rows(&mut tk), [warning], "execute {sql}");
    }
}

fn rows(tk: &mut Session) -> Vec<String> {
    q(tk, "show warnings").iter().map(|row| row.join("|")).collect()
}

/// The events Go's slow-transaction log lists for a PREPARE in a
/// transaction: a text one is a statement, a binary one only starts one.
#[test]
fn a_prepare_leaves_go_transaction_events() {
    let (stack, _users) = super::cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t (id int primary key, v int)"]);
    let opened = ["enter txn", "stmt commit", "stmt end", "insert into t values (1, 1)", "stmt commit", "stmt end"];
    let slept = ["do sleep(0)", "stmt end"];
    let text = "prepare p from 'select * from t where v = 5'";
    for (binary, prepared) in [(false, &[text, "stmt commit", "stmt end"][..]), (true, &[""][..])] {
        exec_all(&mut tk, &["begin", "insert into t values (1, 1)"]);
        if binary {
            tk.node_conn().prepare_general("select * from t where v = 5").expect("prepares");
        } else {
            tk.run(text).expect("prepares");
        }
        exec_all(&mut tk, &["do sleep(0)"]);
        let events = tk.node().txn_events_for_test().events();
        let events = events.iter().map(|event| event.event().to_owned()).collect::<Vec<_>>();
        assert_eq!(events, [&opened, prepared, &slept].concat(), "binary: {binary}");
        exec_all(&mut tk, &["rollback"]);
    }
}

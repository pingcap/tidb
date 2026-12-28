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

//! Go runs `COM_QUERY` and `COM_STMT_EXECUTE` through one `ExecuteStmt`, so a
//! statement leaves the same session behind whichever protocol carried it.

use super::sql_kit::*;
use crate::Session;

/// What a statement left on the session.
#[derive(Debug, PartialEq)]
struct Left {
    answer: String,
    warnings: Vec<String>,
    affected_rows: i64,
    /// Go `TxnCtx.StatementCount`.
    statements: u64,
    /// The transaction manager's events, without the statements' texts.
    events: Vec<String>,
    in_txn: bool,
}

fn run(session: &mut Session, sql: &str, prepared: Option<&crate::domain::session_api::PreparedGeneral>) -> Left {
    let answer = match prepared {
        Some(statement) => session.node_conn().execute_prepared_output(statement, &[]),
        None => session.node_conn().run_statement_output(sql),
    };
    let events = session.node().txn_events_for_test().events();
    Left {
        answer: format!("{answer:?}"),
        warnings: session
            .warnings()
            .iter()
            // Only a prepared statement asks the prepared plan cache.
            .filter(|row| !row.message().starts_with("skip prepared plan-cache"))
            .map(|row| format!("{:?} {} {}", row.warning_level(), row.code(), row.message()))
            .collect(),
        affected_rows: session.vars().prev_row_count,
        statements: session.txn_ctx_statement_count(),
        events: events
            .iter()
            .map(|event| event.event().to_owned())
            .map(|event| if event.starts_with("stmt ") || event.starts_with("txn ") || event.starts_with("enter ") { event } else { "a statement".into() })
            .collect(),
        in_txn: session.in_transaction(),
    }
}

/// The scripts below, each statement once as text and once prepared.
fn compare(setup: &[&str], script: &[&str]) {
    let run_all = |binary: bool| {
        let stack = super::cop_backed_stack().0;
        let mut session = session(&stack, 1970);
        exec_all(&mut session, setup);
        // As a client does: every statement is prepared once, long before.
        let prepared = script
            .iter()
            .map(|sql| binary.then(|| session.node_conn().prepare_general(sql).expect(sql)))
            .collect::<Vec<_>>();
        session.run("select 1").unwrap();
        script.iter().zip(&prepared).map(|(sql, prepared)| run(&mut session, sql, prepared.as_ref())).collect::<Vec<_>>()
    };
    let (text, prepared) = (run_all(false), run_all(true));
    let mut differ = Vec::new();
    for ((sql, text), prepared) in script.iter().zip(&text).zip(&prepared) {
        if text != prepared {
            differ.push(format!("{sql}\n   text     {text:?}\n   prepared {prepared:?}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

const TABLES: [&str; 5] = [
    "set @low = 2",
    "create table t (a int primary key, b int not null, c varchar(3), key(b))",
    "insert into t values (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z')",
    "create global temporary table g (a int primary key, b int) on commit delete rows",
    "create table u (a int primary key auto_increment, b int unique)",
];

#[test]
fn a_prepared_statement_leaves_the_session_a_text_one_does() {
    let script = [
        "select * from t where a = 1",
        "select * from t where b > 1 order by a",
        "update t set b = b + 1 where a = 1",
        "update t set b = b + 1",
        "delete from t where a = 9",
        "insert into u (b) values (1), (2)",
        "insert into u (b) values (1)",
        "insert ignore into u (b) values (1)",
        "select 1 / 0",
        "select * from t where a = 1 and c + 0 = 0",
        "insert into g values (1, 1)",
        "select * from g",
        "set @a = 1",
        "insert into t values (4, null, 'a')",
        "insert into t values (5, 5, 'toolong')",
        "replace into t values (1, 7, 'r')",
    ];
    compare(&TABLES, &script);
}

#[test]
fn a_prepared_statement_counts_in_its_transaction() {
    for begin in ["begin", "begin optimistic", "set autocommit = 0"] {
        let script = [
            begin,
            "select * from t where a = 1",
            "select * from t where b > 1 order by a",
            "select * from t where a = 2 for update",
            "update t set b = b + 1 where a = 1",
            "insert into u (b) values (1)",
            "insert into u (b) values (1)",
            "insert into g values (1, 1)",
            "select * from g",
            "savepoint s",
            "delete from t where b > 2",
            "rollback to s",
            "select 1 / 0",
            "commit",
            "select * from g",
            "select * from t order by a",
        ];
        compare(&TABLES, &script);
    }
}

#[test]
fn a_prepared_statement_that_does_not_run_leaves_what_a_text_one_does() {
    let script = [
        "select * from t where a = 1",
        "insert into t values (1, 1, 'x')",
        // One row at PREPARE, three rows here.
        "set @low = 0",
        "select * from t where a = (select b from t where a > @low)",
        "show errors",
        "select row_count()",
        "update t set b = (select a from t where a > @low)",
        "show errors",
        "select row_count()",
        "begin",
        "update t set b = null where a = 1",
        "update t set b = (select a from t where a > @low)",
        "select * from t where a = (select b from t where a > @low)",
        "rollback",
    ];
    compare(&TABLES, &script);
}

/// With autocommit off a prepared read joins the session's transaction: it
/// reads one snapshot until the COMMIT, whatever others commit meanwhile.
#[test]
fn a_prepared_read_with_autocommit_off_keeps_its_snapshot() {
    let stack = super::cop_backed_stack().0;
    let mut reader = session(&stack, 1971);
    let mut writer = session(&stack, 1972);
    exec_all(&mut reader, &TABLES);
    for (key, sql) in [(1, "select b from t where a = 1"), (2, "select b from t where b > 0 and a = 2 order by b")] {
        let statement = reader.node_conn().prepare_general(sql).unwrap();
        let read = |reader: &mut Session| {
            format!("{:?}", reader.node_conn().execute_prepared_output(&statement, &[]).expect(sql))
        };
        // The second execution takes its plan from the cache.
        read(&mut reader);
        reader.run("set autocommit = 0").unwrap();
        let before = read(&mut reader);
        writer.run(&format!("update t set b = b + 1 where a = {key}")).unwrap();
        assert_eq!(read(&mut reader), before, "{sql}");
        reader.run("commit").unwrap();
        assert_ne!(read(&mut reader), before, "{sql}");
        reader.run("set autocommit = 1").unwrap();
    }
}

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

//! Go `TestSQLCalcFoundRowsPlanningAndClose`
//! (`pkg/executor/sql_calc_found_rows_test.go`). Go's context-cancellation
//! halves have no Rust counterpart (statements carry no `context.Context`)
//! and are not ported.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::domain::resultset_source::ResultSetSource as _;
use crate::tests_support::row_text;
use crate::Session;

fn found_rows(session: &mut Session) -> Vec<Vec<String>> {
    row_text(session.run("select found_rows()"))
}

fn run(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

#[test]
fn sql_calc_found_rows_planning_and_close() {
    let mut session = Session::new();
    session.run("create table found_rows (id int primary key)").unwrap();
    session.run("insert into found_rows values (1), (2), (3)").unwrap();
    let sql = "select SQL_CALC_FOUND_ROWS id from found_rows order by id limit 1";
    // counts across chunks and statements
    {
        let mut session = Session::new();
        session.run("set tidb_init_chunk_size=1, tidb_max_chunk_size=32").unwrap();
        let cte = "with recursive c(n) as (select 1 union all select n+1 from c where n<70) ";
        for _ in 0..2 {
            for (query, count) in [
                (format!("{cte}select n from c limit 35"), "35"),
                (format!("{cte}select SQL_CALC_FOUND_ROWS n from c limit 35"), "70"),
                (format!("{cte}select SQL_CALC_FOUND_ROWS n from c limit 0"), "70"),
                ("select 1 limit 0".to_owned(), "0"),
                ("select 1".to_owned(), "1"),
                (format!("explain analyze {cte}select SQL_CALC_FOUND_ROWS n from c limit 35"), "70"),
            ] {
                run(&mut session, &query);
                assert_eq!(found_rows(&mut session), vec![vec![count]], "{query}");
            }
        }
    }
    // explain counts
    for prefix in ["explain ", "describe ", "explain format='brief' "] {
        run(&mut session, "select SQL_CALC_FOUND_ROWS id from found_rows where id<=2 limit 0");
        run(&mut session, &format!("{prefix}{sql}"));
        assert_eq!(found_rows(&mut session), vec![vec!["2"]], "{prefix}");
    }
    // explain analyze count
    run(&mut session, &format!("explain analyze {sql}"));
    assert_eq!(found_rows(&mut session), vec![vec!["3"]]);
    run(&mut session, "explain analyze select SQL_CALC_FOUND_ROWS id from found_rows where id<0");
    assert_eq!(found_rows(&mut session), vec![vec!["0"]]);
    let plan_rows = run(&mut session, "explain analyze select id from found_rows").len();
    assert_eq!(found_rows(&mut session), vec![vec![plan_rows.to_string()]]);

    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let guard = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/afterCalcFoundRowsData",
        move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        },
    );
    run(&mut session, &format!("explain {sql}"));
    session.run(&format!("prepare st from '{sql}'")).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0, "EXPLAIN and PREPARE must not execute data");
    assert_eq!(run(&mut session, "execute st"), vec![vec!["1"]]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(found_rows(&mut session), vec![vec!["3"]]);
    // Closing an unread result must release the data child without counting.
    let mut result = crate::tests_support::execute_stmt(&mut session, sql).expect("rows expected");
    result.source().close().unwrap();
    drop(result);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(guard);
    // A later normal statement does not inherit an unpublished count.
    run(&mut session, "select 1");
    assert_eq!(found_rows(&mut session), vec![vec!["1"]]);
}

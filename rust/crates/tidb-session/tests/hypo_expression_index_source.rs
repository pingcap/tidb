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

//! Go c09f6278deb (`TestHypoIndexHint`'s expression section): a hypothetical
//! expression index keeps its hidden columns, so EXPLAIN plans a range over
//! it and `SHOW CREATE TABLE` prints its expression parts, while execution,
//! other sessions and the stored table never see those columns.

use crate::support::testkit::TestKit;

fn check_range(tk: &mut TestKit, sql: &str, index: &str, range: &str) {
    let plan = format!(
        "{:?}",
        tk.must_query(&format!("explain format = 'brief' {sql}"))
            .rows()
    );
    assert!(plan.contains("IndexRangeScan"), "{sql}: {plan}");
    assert!(plan.contains(&format!("index:{index}(")), "{sql}: {plan}");
    assert!(plan.contains(&format!("range:{range}")), "{sql}: {plan}");
}

fn show_create(tk: &mut TestKit, table: &str) -> String {
    tk.must_query(&format!("show create table {table}")).rows()[0][1].clone()
}

#[test]
fn hypothetical_expression_indexes_keep_their_hidden_columns() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t1 (a int, b int, c int)");
    tk.must_exec("insert into t1 values (41, 41, 44)");
    tk.must_exec("create index hypo_expr_a type hypo on t1 ((a + 1))");
    check_range(
        &mut tk,
        "select * from t1 where a + 1 = 42",
        "hypo_expr_a",
        "[42,42]",
    );
    tk.must_exec("create index hypo_expr_bc type hypo on t1 ((b + 2), c)");
    check_range(
        &mut tk,
        "select b + 2, c from t1 where b + 2 = 43 and c = 44",
        "hypo_expr_bc",
        "[43 44,43 44]",
    );
    let text = show_create(&mut tk, "t1");
    assert!(
        text.contains("KEY `hypo_expr_a` ((`a` + 1)) /* HYPO INDEX */"),
        "{text}"
    );
    assert!(
        text.contains("KEY `hypo_expr_bc` ((`b` + 2),`c`) /* HYPO INDEX */"),
        "{text}"
    );

    // The hypothetical columns do not leak into execution or another session.
    tk.must_query("select * from t1").check(["41 41 44"]);
    let mut other = tk.new_tk();
    assert!(!show_create(&mut other, "test.t1").contains("HYPO INDEX"));
    other
        .must_query("select * from test.t1")
        .check(["41 41 44"]);
    tk.must_query("select count(*) from information_schema.columns where table_schema = 'test' and table_name = 't1'")
        .check(["3"]);
    tk.must_query("select count(*) from information_schema.tidb_indexes where table_schema = 'test' and table_name = 't1'")
        .check(["0"]);

    tk.must_exec("drop hypo index hypo_expr_a on t1");
    check_range(
        &mut tk,
        "select b + 2, c from t1 where b + 2 = 43 and c = 44",
        "hypo_expr_bc",
        "[43 44,43 44]",
    );
    tk.must_exec("drop hypo index hypo_expr_bc on t1");
    let plan = format!(
        "{:?}",
        tk.must_query("explain format = 'brief' select * from t1 where a + 1 = 42")
            .rows()
    );
    assert!(!plan.contains("IndexRangeScan"), "{plan}");
    assert!(!show_create(&mut tk, "t1").contains("HYPO INDEX"));
}

/// Go `TestCreateUniqueIndexOnMaterializedView`'s hypothetical lines: an
/// expression hypothetical index on a base table is session-local, created
/// and dropped without a job.
#[test]
fn hypothetical_expression_index_creates_and_drops() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t_hypo_base (id int primary key, v1 int)");
    tk.must_exec("create index idx_base_hypo_expr type hypo on t_hypo_base ((v1 + 1))");
    tk.must_exec("drop hypo index idx_base_hypo_expr on t_hypo_base");
    tk.must_exec("create index idx_base_hypo type hypo on t_hypo_base (v1)");
    tk.must_exec("drop hypo index idx_base_hypo on t_hypo_base");
}

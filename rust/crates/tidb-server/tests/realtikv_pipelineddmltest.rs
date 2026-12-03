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

//! Go `tests/realtikvtest/pipelineddmltest` cases that need a real TiKV:
//! a reader reads through a committed transaction's secondary locks
//! (`Context.committed_locks`), which only TiKV's coprocessor honors.

use crate::realtikvtest::Tk;

/// Go `prepareData`.
fn prepare_data(tk: &mut Tk) {
    tk.must_exec("drop table if exists t, _t");
    tk.must_exec("create table t (a int primary key, b int)");
    tk.must_exec("create table _t like t");
    let mut results = Vec::new();
    for i in 0..100 {
        tk.must_exec(&format!("insert into t values ({i}, {i})"));
        results.push(format!("{i} {i}"));
    }
    let results: Vec<&str> = results.iter().map(String::as_str).collect();
    tk.check("select * from t order by a asc", &results);
}

/// Go `compareTables`.
fn compare_tables(tk: &mut Tk, t1: &str, t2: &str) {
    let mut left = tk.must_query(&format!("select * from {t1}"));
    let mut right = tk.must_query(&format!("select * from {t2}"));
    left.sort();
    right.sort();
    assert_eq!(left, right);
}

/// Go `TestPipelinedDMLCommitSkipSecondaries`.
#[test]
fn test_pipelined_dml_commit_skip_secondaries() {
    let _thresholds = [
        tidb_failpoint::enable_for_test("tikvclient/pipelinedMemDBMinFlushKeys", "return(10)"),
        tidb_failpoint::enable_for_test("tikvclient/pipelinedMemDBMinFlushSize", "return(100)"),
        tidb_failpoint::enable_for_test(
            "tikvclient/pipelinedMemDBForceFlushSizeThreshold",
            "return(10240)",
        ),
    ];
    let _skip = tidb_failpoint::enable_for_test("tikvclient/pipelinedSkipResolveLock", "return");
    let store = realtikv!();
    let mut tk = store.new_tk();
    tk.must_exec("use test");
    prepare_data(&mut tk);
    tk.must_exec("set session tidb_dml_type = bulk");
    tk.must_exec("insert into _t select * from t");
    assert_eq!(tk.affected_rows(), 100);
    compare_tables(&mut tk, "t", "_t");

    tk.must_exec("insert into t select a + 100, b from t");
    assert_eq!(tk.affected_rows(), 100);
    tk.check("select count(1) from t", &["200"]);
}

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

//! Go `tidb_enable_mutation_checker`: with it on, every `AddRecord` /
//! `UpdateRecord` checks the mutations it staged (`CheckDataConsistency`),
//! and consistent writes pass it.

use crate::support::testkit::TestKit;

#[test]
fn consistent_writes_pass_the_mutation_checker() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_mutation_checker = 1");
    tk.must_exec(
        "create table mc_t (a int primary key, b varchar(10), c int, key(b), unique key(c))",
    );
    tk.must_exec("insert into mc_t values (1, 'x', 10), (2, 'y', 20)");
    tk.must_exec("update mc_t set b = 'z' where a = 1");
    tk.must_exec("update mc_t set a = 3 where a = 2");
    tk.must_exec("insert into mc_t values (1, 'w', 30) on duplicate key update b = 'v'");
    tk.must_exec("replace into mc_t values (3, 'u', 40)");
    tk.must_exec("delete from mc_t where a = 1");
    let rows = tk.must_query("select a, b, c from mc_t order by a");
    assert_eq!(
        rows.rows(),
        &[vec!["3".to_owned(), "u".to_owned(), "40".to_owned()]]
    );
}

const CORRUPT_MUTATIONS: &str = "github.com/pingcap/tidb/pkg/table/tables/corruptMutations";

/// Go `corruptMutations` / `injectMutationError`: the injected corruption
/// reaches the buffer before `CheckDataConsistency`, which rejects an extra
/// index mutation on INSERT (its handle is not the row's) and on DELETE (its
/// value is not the removed row's; Go checks `RemoveRecord` too). The
/// commands that remove a buffered key panic, as client-go's ART does not
/// support `RemoveFromBuffer`.
#[test]
fn corrupted_mutations_are_caught_by_the_mutation_checker() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_mutation_checker = 1");
    tk.must_exec("create table mc_corrupt (a int primary key, b int, key(b))");
    {
        let _fp = tidb_failpoint::enable_for_test(CORRUPT_MUTATIONS, r#"return("extraIndex")"#);
        let err = tk.must_get_err_code("insert into mc_corrupt values (1, 10)", 8139);
        assert!(
            err.message
                .starts_with("writing inconsistent data in table: mc_corrupt, index: b, "),
            "{}",
            err.message
        );
    }
    {
        let _fp = tidb_failpoint::enable_for_test(CORRUPT_MUTATIONS, r#"return("bogus")"#);
        let err = tk.must_get_err_code("insert into mc_corrupt values (1, 10)", 1105);
        assert_eq!(err.message, "unknown command to corrupt mutation: bogus");
    }
}

/// Go `corruptMutations` on `RemoveRecord`, which Go checks too.
#[test]
fn corrupted_mutations_are_caught_on_delete() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_mutation_checker = 1");
    tk.must_exec("create table mc_unique (a int primary key, c int, unique key(c))");
    tk.must_exec("insert into mc_unique values (1, 10)");
    {
        let _fp = tidb_failpoint::enable_for_test(CORRUPT_MUTATIONS, r#"return("extraIndex")"#);
        let err = tk.must_get_err_code("delete from mc_unique where a = 1", 8140);
        assert!(
            err.message
                .starts_with("writing inconsistent data in table: mc_unique, index: c, col: c, "),
            "{}",
            err.message
        );
    }
    tk.must_query("select a, c from mc_unique").check(["1 10"]);
    tk.must_exec("delete from mc_unique where a = 1");
    tk.must_query("select count(*) from mc_unique").check(["0"]);
}

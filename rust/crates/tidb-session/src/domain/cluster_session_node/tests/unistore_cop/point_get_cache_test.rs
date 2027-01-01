// Copyright 2027 PingCAP, Inc.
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

//! Go `pkg/executor/point_get_test.go`'s tests of `tidb_enable_point_get_cache`.

use super::sql_kit::*;
use super::*;

/// Go `TestMemCacheReadLock`.
#[test]
fn test_mem_cache_read_lock() {
    tidb_config::config_tree::config::update_global(|config| config.enable_table_lock = true);
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 3283);
    exec_all(
        &mut tk,
        &[
            "set tidb_enable_point_get_cache = on",
            "create table point (id int primary key, c int, d varchar(10), unique c_d (c, d))",
            "insert point values (1, 1, 'a')",
            "insert point values (2, 2, 'b')",
            // Simply check the cached results.
            "lock tables point read",
        ],
    );
    for _ in 0..2 {
        assert_eq!(q(&mut tk, "select id from point where id = 1"), [["1"]]);
    }
    exec_all(&mut tk, &["unlock tables"]);
    for (sql, reads_again) in [
        ("explain analyze select * from point where id = 1", false),
        ("explain analyze select * from point where id in (1, 2)", false),
        // Cases for not exist keys.
        ("explain analyze select * from point where id = 3", true),
        ("explain analyze select * from point where id in (1, 3)", true),
        ("explain analyze select * from point where id in (3, 4)", true),
    ] {
        let read = |tk: &mut Session, expected: bool, when: &str| {
            let plan = q(tk, sql);
            assert_eq!(plan.len(), 1, "{sql}");
            assert_eq!(plan[0].join(" ").contains("num_rpc"), expected, "{when}: {sql}: {plan:?}");
        };
        for _ in 0..2 {
            exec_all(&mut tk, &["lock tables point read"]);
            read(&mut tk, true, "first read under the lock");
            read(&mut tk, reads_again, "second read under the lock");
            exec_all(&mut tk, &["unlock tables"]);
            read(&mut tk, true, "unlocked");
        }
    }
    // Without the variable nothing is cached.
    exec_all(&mut tk, &["set tidb_enable_point_get_cache = off", "lock tables point read"]);
    for _ in 0..2 {
        let plan = q(&mut tk, "explain analyze select * from point where id = 1");
        assert!(plan[0].join(" ").contains("num_rpc"), "{plan:?}");
    }
}

/// Go `TestPartitionMemCacheReadLock`.
#[test]
fn test_partition_mem_cache_read_lock() {
    tidb_config::config_tree::config::update_global(|config| config.enable_table_lock = true);
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 3284);
    exec_all(
        &mut tk,
        &[
            "set tidb_enable_point_get_cache = on",
            "create table point (id int unique key, c int, d varchar(10)) partition by hash (id) partitions 4",
            "insert point values (1, 1, 'a')",
            "insert point values (2, 2, 'b')",
        ],
    );
    // Confirm _tidb_rowid will not be duplicated.
    assert_eq!(q(&mut tk, "select distinct(_tidb_rowid) from point order by _tidb_rowid"), [["1"], ["2"]]);
    exec_all(&mut tk, &["lock tables point read"]);
    assert_eq!(q(&mut tk, "select _tidb_rowid from point where id = 1"), [["1"]]);
    exec_all(&mut tk, &["unlock tables"]);
    assert_eq!(q(&mut tk, "select _tidb_rowid from point where id = 1"), [["1"]]);
    // Test cache release after unlocking tables.
    exec_all(&mut tk, &["update point set id = -id", "lock tables point read"]);
    assert!(q(&mut tk, "select _tidb_rowid from point where id = 1").is_empty());
    for (id, row_id) in [(-1, "1"), (-1, "1"), (-2, "2")] {
        assert_eq!(q(&mut tk, &format!("select _tidb_rowid from point where id = {id}")), [[row_id]]);
    }
    exec_all(&mut tk, &["unlock tables"]);
}

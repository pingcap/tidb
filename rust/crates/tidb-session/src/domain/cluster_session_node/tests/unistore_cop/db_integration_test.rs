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

//! Go `pkg/ddl/db_integration_test.go`: the allocators of a table after a
//! multi-schema change that adds, drops or rebases one of them.

use super::sql_kit::*;
use super::*;

/// The low bits of an AUTO_RANDOM(5) value: the allocated part.
const AUTO_RAND_5_MASK: u64 = (1 << 58) - 1;

/// Go `TestMultiSchemaChangeAllocatorReconcile` (with `TestBuildAllocsForCreateTableReconcile` and
/// `TestApplyDiffWarmAllocatorReconcileV1V2`, whose allocators Rust makes on
/// first use), under both forms of the schema cache.
#[test]
fn test_multi_schema_change_allocator_reconcile() {
    for (n, size) in [0, 100 << 20].into_iter().enumerate() {
        let (stack, _users) = cop_backed_stack();
        let mut tk = session(&stack, 2203 + n as u64);
        exec_all(&mut tk, &[&format!("set @@global.tidb_schema_cache_size = {size}")]);
        auto_inc_to_auto_random(&mut tk);
        dual_allocator_rebase_multi_schema(&mut tk);
        auto_random_rebase_and_cache_modify(&mut tk);
        narrow_auto_inc_signedness_preserves_cache(&mut tk);
        remove_large_unsigned_auto_inc_keeps_rowid_working(&mut tk);
    }
}

fn cache_clause(cache: u8) -> &'static str {
    if cache > 0 { " auto_id_cache=1" } else { "" }
}

fn auto_inc_to_auto_random(tk: &mut Session) {
    exec_all(tk, &["set @@tidb_allow_remove_auto_inc = true"]);
    for cache in [0, 1] {
        for alter in [
            "alter table t modify column id bigint auto_random(5), add column x int",
            "alter table t add index idx_v(v), modify column id bigint auto_random(5)",
        ] {
            exec_all(
                tk,
                &[
                    &format!(
                        "create table t (id bigint primary key clustered auto_increment, v int){}",
                        cache_clause(cache)
                    ),
                    "insert into t(v) values (1), (2)",
                    "insert into t values (100, 3)",
                    alter,
                    "insert into t(v) values (4)",
                    "insert into t(v) values (5)",
                ],
            );
            let ids = |v| format!("select id & {AUTO_RAND_5_MASK} from t where v = {v}");
            let first: u64 = q(tk, &ids(4))[0][0].parse().unwrap();
            assert!(first > 100, "auto_id_cache {cache}, {alter}: {first}");
            assert_eq!(q(tk, &ids(5)), [[(first + 1).to_string()]], "auto_id_cache {cache}, {alter}");
            assert_eq!(q(tk, "select count(*) from t"), [["5"]]);
            exec_all(tk, &["admin check table t", "drop table t"]);
        }
    }
}

fn dual_allocator_rebase_multi_schema(tk: &mut Session) {
    for cache in [0, 1] {
        exec_all(
            tk,
            &[
                &format!(
                    "create table t (a bigint primary key clustered auto_random(5), b int auto_increment unique){}",
                    cache_clause(cache)
                ),
                "insert into t values ()",
            ],
        );
        assert_eq!(q(tk, &format!("select a & {AUTO_RAND_5_MASK}, b from t")), [["1", "1"]]);
        exec_all(tk, &["alter table t auto_increment = 3000000, add column x int", "insert into t(x) values (10)"]);
        // The AUTO_RANDOM allocator goes on; the rebased one starts again.
        assert_eq!(
            q(tk, &format!("select a & {AUTO_RAND_5_MASK}, b from t where x = 10")),
            [["2", "3000000"]],
            "auto_id_cache {cache}"
        );
        exec_all(tk, &["admin check table t", "drop table t"]);
    }
}

fn auto_random_rebase_and_cache_modify(tk: &mut Session) {
    exec_all(
        tk,
        &[
            "create table t1 (a bigint primary key clustered auto_random(5), b int auto_increment unique) auto_id_cache=1",
            "insert into t1 values ()",
            "alter table t1 auto_random_base = 3000000",
            "insert into t1 values ()",
        ],
    );
    assert_eq!(q(tk, &format!("select max(a & {AUTO_RAND_5_MASK}), max(b) from t1")), [["3000000", "2"]]);
    exec_all(
        tk,
        &[
            "create table t2 (a bigint primary key clustered auto_random(5)) auto_id_cache=100",
            "insert into t2 values ()",
            "alter table t2 auto_id_cache = 5",
            "insert into t2 values ()",
        ],
    );
    assert_eq!(q(tk, &format!("select a & {AUTO_RAND_5_MASK} from t2 order by 1")), [["1"], ["101"]]);
    exec_all(tk, &["admin check table t1", "admin check table t2", "drop table t1, t2"]);
}

fn narrow_auto_inc_signedness_preserves_cache(tk: &mut Session) {
    exec_all(
        tk,
        &[
            "create table t (id int primary key clustered, b tinyint auto_increment unique) auto_id_cache=300",
            "insert into t(id) values (1)",
            "alter table t modify column b tinyint unsigned auto_increment",
            "insert into t(id) values (2)",
        ],
    );
    assert_eq!(q(tk, "select id, b from t order by id"), [["1", "1"], ["2", "2"]]);
    exec_all(tk, &["admin check table t", "drop table t"]);
}

fn remove_large_unsigned_auto_inc_keeps_rowid_working(tk: &mut Session) {
    exec_all(
        tk,
        &[
            "create table t (a bigint unsigned auto_increment unique)",
            "alter table t auto_increment = 12345678901234567890",
            "insert into t values ()",
            "alter table t modify column a bigint unsigned not null",
            "insert into t values (7)",
        ],
    );
    assert_eq!(q(tk, "select a from t order by a"), [["7"], ["12345678901234567890"]]);
    exec_all(tk, &["admin check table t", "drop table t"]);
}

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

//! Go `pkg/statistics/handle/usage`'s tests: `index_usage_integration_test.go`
//! and `session_stats_collect_test.go`.

use std::sync::Arc;
use std::time::Duration;

use tidb_stats_handle_usage::Tracker;
use tidb_stats_handle_usage_indexusage::{new_sample, Sample};

use crate::testkit::TestKit;

/// Go `dom.StatsHandle().Usage()`.
fn usage(tk: &mut TestKit) -> Arc<Tracker> {
    Arc::clone(tk.session().domain_handle().unwrap().stats_handle().usage())
}

/// Go `TestGCIndexUsage`.
#[test]
fn test_gc_index_usage() {
    const TABLE_COUNT: usize = 10;
    const INDEX_COUNT: usize = 10;
    let mut tk = TestKit::new();
    for i in 0..TABLE_COUNT {
        let columns: Vec<_> = (0..INDEX_COUNT).map(|j| format!("id{j} int, key test_id{j} (id{j})")).collect();
        tk.must_exec(&format!("CREATE TABLE t{i} ({})", columns.join(",")));
    }
    let usage = usage(&mut tk);
    let mut collector = usage.new_session_index_usage_collector();
    let tables: Vec<(i64, Vec<(i64, String)>)> = (0..TABLE_COUNT)
        .map(|i| {
            let table = tk.get_table_by_name("test", &format!("t{i}")).meta();
            let table = table.read();
            let index = |index: tidb_model::GoShared<tidb_model::IndexInfo>| {
                let index = index.read();
                (index.id, index.name.original().to_owned())
            };
            (table.id, table.indices.iter_deref().map(|i| index(i.clone())).collect())
        })
        .collect();
    for (table_id, indices) in &tables {
        for (index_id, _) in indices {
            collector.update(*table_id, *index_id, new_sample(1, 2, 3, 4));
        }
    }
    collector.flush();
    // Close it. It'll no longer receive any updates.
    usage.close();

    let verify = |exist: &dyn Fn(usize, i64) -> bool| {
        for (position, (table_id, indices)) in tables.iter().enumerate() {
            for (index_id, _) in indices {
                let info = usage.get_index_usage(*table_id, *index_id);
                if exist(position, *index_id) {
                    assert_eq!((info.query_total, info.kv_req_total, info.row_access_total), (1, 2, 3));
                    assert_eq!(info.percentage_access, [0, 0, 0, 0, 0, 1, 0]);
                } else {
                    assert_eq!(info, Sample::default());
                }
            }
        }
    };
    // before GC
    verify(&|_, _| true);

    // drop index whose ID is greater or equal than 5
    for (position, (_, indices)) in tables.iter().enumerate() {
        for (_, name) in indices.iter().filter(|(id, _)| *id >= 5) {
            tk.must_exec(&format!("DROP INDEX {name} ON t{position}"));
        }
    }
    usage.gc_index_usage().unwrap();
    verify(&|_, index_id| index_id < 5);

    // drop table whose position is greater or equal than 5
    for position in 5..TABLE_COUNT {
        tk.must_exec(&format!("DROP TABLE t{position}"));
    }
    usage.gc_index_usage().unwrap();
    verify(&|position, index_id| index_id < 5 && position < 5);
}

/// The stored `last_used_at` of `t`'s column `a` after a statement used it.
fn touch(tk: &mut TestKit) -> String {
    tk.must_query("select * from t where a > 0").check_empty();
    usage(tk).dump_col_stats_usage_to_kv().unwrap();
    let of_a = column_a(tk);
    let rows = tk.must_query(&format!("select last_used_at from mysql.column_stats_usage where {of_a}"));
    let rows = rows.rows();
    assert_eq!(rows.len(), 1);
    rows[0][0].clone()
}

fn column_a(tk: &mut TestKit) -> String {
    let table = tk.get_table_by_name("test", "t").meta();
    let table = table.read();
    let column_id = table.columns.iter_deref().next().unwrap().read().id;
    format!("table_id = {} and column_id = {column_id}", table.id)
}

/// Go `TestPredicateUsage_FirstTouchCreatesRow`.
#[test]
fn test_predicate_usage_first_touch_creates_row() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    assert_ne!(touch(&mut tk), "<nil>");
}

/// Go `TestPredicateUsage_NoBumpWithinThrottle`.
#[test]
fn test_predicate_usage_no_bump_within_throttle() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    touch(&mut tk);
    // Go compares two touches, which a second may not tell apart.
    let an_hour_ago = "last_used_at = date_sub(last_used_at, interval 1 hour)";
    let of_a = column_a(&mut tk);
    tk.must_exec(&format!("update mysql.column_stats_usage set {an_hour_ago} where {of_a}"));
    let stored = tk.must_query("select last_used_at from mysql.column_stats_usage").rows()[0][0].clone();
    assert_eq!(touch(&mut tk), stored);
}

/// Go `TestPredicateUsage_BumpAfterOldStoredValue`.
#[test]
fn test_predicate_usage_bump_after_old_stored_value() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    touch(&mut tk);
    let of_a = column_a(&mut tk);
    tk.must_exec(&format!("update mysql.column_stats_usage set last_used_at = '2000-01-01 00:00:00' where {of_a}"));
    assert_ne!(touch(&mut tk), "2000-01-01 00:00:00");
}

/// Go `TestDumpStatsDeltaPersistsInitTime`.
#[test]
fn test_dump_stats_delta_persists_init_time() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int)");
    tk.must_exec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)");
    usage(&mut tk).dump_stats_delta_to_kv(true, &[]).unwrap();
    tk.must_exec("analyze table t");
    let table_id = tk.get_table_by_name("test", "t").meta().read().id;
    let modify_count = format!("select modify_count from mysql.stats_meta where table_id = {table_id}");

    tidb_stats_handle_usage::set_dump_stats_delta_ratio_for_test(0.5);
    tk.must_exec("insert into t values (11)");
    usage(&mut tk).dump_stats_delta_to_kv(false, &[]).unwrap();
    tk.must_query(&modify_count).check(["0"]);

    // Any time since the dump above, which set the delta's `InitTime`.
    tidb_stats_handle_usage::set_dump_stats_max_duration_for_test(Duration::ZERO);
    std::thread::sleep(Duration::from_millis(1));
    usage(&mut tk).dump_stats_delta_to_kv(false, &[]).unwrap();
    tk.must_query(&modify_count).check(["1"]);
}

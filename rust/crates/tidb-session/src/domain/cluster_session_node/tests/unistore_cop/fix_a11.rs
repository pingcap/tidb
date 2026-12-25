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

//! Statements about statistics and TTL whose answers differed from Go's
//! (`testdata/fix_a11_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a11_go.txt":
    priority_queue_switch,
    stats_meta_bucket_locks,
    global_merge_ignores_cm_sketches,
}

/// Go `writeDatum` writes a key's bytes raw, so a TTL DELETE finds the rows
/// whose string key is not UTF-8, by the key's index range.
#[test]
fn a_ttl_delete_finds_keys_that_are_not_utf8() {
    let (stack, _store) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    for (charset, key) in [("latin1", b"A\xe9".as_slice()), ("utf8mb4", b"A\xff".as_slice())] {
        q(&mut tk, &format!("create table l_{charset} (k varchar(20) charset {charset} primary key clustered)"));
        q(&mut tk, "set tidb_skip_utf8_check = 1");
        let hex: String = key.iter().map(|byte| format!("{byte:02x}")).collect();
        q(&mut tk, &format!("insert into l_{charset} values (x'{hex}'), ('good')"));
        let literal = |value: &[u8]| {
            tidb_ttl::sql_builder::format_sql_datum(
                &tidb_datatype::Datum::new_string_datum(value.to_vec()),
                &tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Varchar),
            )
            .expect("the key is written")
        };
        q(&mut tk, &format!("delete low_priority from l_{charset} where k in ({}, {})", literal(key), literal(b"good")));
        assert_eq!(q(&mut tk, &format!("select count(*) from l_{charset}")), [["0"]], "{charset}");
    }
}

/// Go `loadHistogramAndTopN` takes the nil histogram of a partition whose row
/// is gone and merges the others: the row is deleted after the merge checked
/// it, while the merge waits before it loads the histograms.
#[test]
fn a_global_merge_goes_on_without_a_vanished_partition_histogram() {
    let (stack, _store) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    for sql in [
        "set @@tidb_partition_prune_mode = 'dynamic'",
        "create table t (a int) partition by range (a) (partition p0 values less than (10), \
         partition p1 values less than (20), partition p2 values less than (30))",
        "insert into t values (1), (2), (11), (12), (21), (22)",
    ] {
        q(&mut tk, sql);
    }
    crate::testkit::commits_land_before_analyze(&tk, "analyze table t");
    q(&mut tk, "analyze table t");
    q(&mut tk, "insert into t values (3), (4), (5)");
    q(&mut tk, "flush stats_delta *.*");
    crate::testkit::commits_land_before_analyze(&tk, "analyze table t partition p0");

    q(&mut tk, "set global tidb_stmt_summary_internal_query = 1");
    let paused = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/PanicInIOWorker",
        "pause",
    );
    let mut other = session(&stack, 2);
    tidb_goruntime::thread::scope(|scope| {
        let analyze = scope.spawn(|| q(&mut tk, "analyze table t partition p0"));
        // The three partitions' sketches are read right before the pause.
        let sketch_reads = "select ifnull(sum(exec_count), 0) >= 3 from information_schema.statements_summary \
                            where digest_text like 'select%from `mysql` . `stats_fm_sketch`%'";
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while q(&mut other, sketch_reads) != [["1"]] {
            assert!(std::time::Instant::now() < deadline, "the merge reads the sketches");
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        }
        q(
            &mut other,
            "delete from mysql.stats_histograms where table_id = (select tidb_partition_id from information_schema.partitions \
             where table_schema = 'test' and table_name = 't' and partition_name = 'p1')",
        );
        drop(paused);
        analyze.join().expect("ANALYZE finishes");
    });
    let global = "select distinct_count from mysql.stats_histograms where table_id = \
                  (select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't')";
    assert_eq!(q(&mut tk, global), [["9"]]);
}

/// Go `TestDumpStatsDeltaNextToBlockedDump`'s dumps: a dump of a table whose
/// ID is in the bucket a blocked dump holds waits for that bucket, with no
/// row locked.
#[test]
fn a_dump_waits_for_the_bucket_of_a_blocked_dump_with_no_row_locked() {
    let (stack, _store) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    q(&mut tk, "create table t1 (a int)");
    q(&mut tk, "create table t2 (a int)");
    let table_id = |tk: &mut crate::Session, name: &str| -> i64 {
        q(tk, &format!("select tidb_table_id from information_schema.tables where table_schema = database() and table_name = '{name}'"))[0][0]
            .parse()
            .expect("a table ID")
    };
    let width = tidb_stats_handle_storage::update::STATS_META_LOCK_BUCKET_WIDTH;
    let (mut t1, mut t2) = (table_id(&mut tk, "t1"), table_id(&mut tk, "t2"));
    if t1 / width != t2 / width {
        // t1 has the last table ID of a bucket: use t2 as t1 and the next table as t2.
        q(&mut tk, "drop table t1");
        q(&mut tk, "rename table t2 to t1");
        q(&mut tk, "create table t2 (a int)");
        (t1, t2) = (table_id(&mut tk, "t1"), table_id(&mut tk, "t2"));
    }
    assert_eq!(t1 / width, t2 / width);

    // The first dump waits for the stats_meta row of t1.
    let mut tk_lock = session(&stack, 2);
    q(&mut tk_lock, "begin pessimistic");
    q(&mut tk_lock, &format!("select * from mysql.stats_meta where table_id = {t1} for update"));
    q(&mut tk, "insert into t1 values (2)");
    let dump = |table_id: i64| {
        let factory = Arc::clone(&stack.factory);
        std::thread::spawn(move || factory.dump_stats_delta_to_kv(true, &[table_id]))
    };
    let first = dump(t1);
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(500));
    assert!(!first.is_finished(), "the row lock blocks the dump of t1");

    // The second dump writes t2, whose ID is in the same bucket.
    q(&mut tk, "insert into t2 values (2)");
    let second = dump(t2);
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(500));
    assert!(!second.is_finished(), "the dump of t1 holds the bucket of t2");

    // It waits with no row lock held.
    let mut tk_row = session(&stack, 3);
    q(&mut tk_row, "begin pessimistic");
    let nowait = format!("select * from mysql.stats_meta where table_id = {t2} for update nowait");
    // Go only runs the read: it must not meet a lock.
    q(&mut tk_row, &nowait);
    q(&mut tk_row, "rollback");

    q(&mut tk_lock, "rollback");
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    assert_eq!(
        q(&mut tk, &format!("select table_id, modify_count from mysql.stats_meta where table_id in ({t1}, {t2}) order by table_id")),
        [[t1.to_string(), "1".to_owned()], [t2.to_string(), "1".to_owned()]]
    );
}

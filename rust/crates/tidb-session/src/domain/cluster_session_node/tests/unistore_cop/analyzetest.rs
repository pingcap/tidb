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

//! Go `pkg/executor/test/analyzetest` and `pkg/statistics/integration_test.go`
//! ANALYZE tests, through SQL on the cluster stack as Go's run through the
//! testkit (whose statistics lease is zero).

use super::*;
use std::collections::HashMap;

fn stack_and_session(connection: u64) -> (UnistoreClusterStack, Arc<ConfiguredUserStore>, Session) {
    stack_and_session_with_lease(connection, tidb_domain_core::node_config::StatsLease::Zero)
}

fn stack_and_session_with_lease(
    connection: u64,
    lease: tidb_domain_core::node_config::StatsLease,
) -> (UnistoreClusterStack, Arc<ConfiguredUserStore>, Session) {
    let (stack, users) = cop_backed_stack_with_stats_lease(Some(lease));
    let mut session = stack
        .factory
        .open_session(session_context(connection))
        .expect("session opens");
    rows(&mut session, "USE test");
    (stack, users, session)
}

/// Go `analyzehelper.TriggerPredicateColumnsCollection`: one predicate read
/// per column, then `DumpColStatsUsageToKV`.
fn trigger_predicate_columns_collection(
    stack: &UnistoreClusterStack,
    session: &mut Session,
    table: &str,
    columns: &[&str],
) {
    for column in columns {
        rows(session, &format!("SELECT * FROM {table} WHERE {column} = '1'"));
    }
    stack
        .factory
        .stats_handle().usage().dump_col_stats_usage_to_kv()
        .expect("predicate-column usage dump");
}

fn partition_ids(session: &mut Session, table: &str) -> Vec<i64> {
    displayed(rows(
        session,
        &format!(
            "SELECT TIDB_PARTITION_ID FROM information_schema.partitions \
             WHERE table_schema = 'test' AND table_name = '{table}' ORDER BY PARTITION_ORDINAL_POSITION"
        ),
    ))
    .into_iter()
    .map(|row| row[0].parse().expect("partition id"))
    .collect()
}

fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.sort();
    rows
}

fn joined(rows: Vec<Vec<String>>) -> Vec<String> {
    rows.into_iter().map(|row| row.join(" ")).collect()
}

/// Rows as bytes, so a binary sort key compares as Go's `Check` compares it.
fn byte_rows(rows: Vec<Vec<Datum>>) -> Vec<Vec<u8>> {
    rows.into_iter()
        .map(|row| {
            let mut out = Vec::new();
            for (i, datum) in row.into_iter().enumerate() {
                if i > 0 {
                    out.push(b' ');
                }
                match datum {
                    Datum::Bytes(bytes) => out.extend_from_slice(&bytes),
                    Datum::String(text) => out.extend_from_slice(text.bytes()),
                    Datum::Null => out.extend_from_slice(b"NULL"),
                    other => out.extend_from_slice(displayed(vec![vec![other]])[0][0].as_bytes()),
                }
            }
            out
        })
        .collect()
}

/// Go `TestAnalyzePartition` (static prune mode). Go's testkit lease is
/// zero, whose `loadStatsWorker` still reloads every changed table each three
/// seconds; a reload landing between the partition ANALYZE (which flushes the
/// whole table's deltas) and the checks would load the other partitions, so
/// this runs with no reload worker (Go's negative lease).
#[test]
fn test_analyze_partition() {
    let (stack, _users, mut session) =
        stack_and_session_with_lease(401, tidb_domain_core::node_config::StatsLease::Disabled);
    rows(&mut session, "set @@tidb_partition_prune_mode = 'static'");
    rows(&mut session, "set @@tidb_analyze_version = 2");
    let create_table = "CREATE TABLE t (a int, b int, c varchar(10), primary key(a), index idx(b)) \
        PARTITION BY RANGE ( a ) (PARTITION p0 VALUES LESS THAN (6), PARTITION p1 VALUES LESS THAN (11), \
        PARTITION p2 VALUES LESS THAN (16), PARTITION p3 VALUES LESS THAN (21))";
    rows(&mut session, create_table);
    for i in 1..21 {
        rows(&mut session, &format!("insert into t values ({i}, {i}, \"hello\")"));
    }
    trigger_predicate_columns_collection(&stack, &mut session, "t", &["c"]);
    rows(&mut session, "analyze table t");
    for id in partition_ids(&mut session, "t") {
        let table = session.node().stats_table(id).expect("an analyzed partition");
        assert!(!table.hist_coll.pseudo);
        assert_eq!(table.hist_coll.column_count(), 3);
        assert_eq!(table.hist_coll.index_count(), 1);
        table.hist_coll.for_each_column(|_, column| {
            assert!(column.histogram.len() + column.top_n.as_ref().map_or(0, |topn| topn.num()) > 0);
            false
        });
        table.hist_coll.for_each_index(|_, index| {
            assert!(index.histogram.len() + index.top_n.as_ref().map_or(0, |topn| topn.num()) > 0);
            false
        });
    }

    rows(&mut session, "drop table t");
    rows(&mut session, create_table);
    for i in 1..21 {
        rows(&mut session, &format!("insert into t values ({i}, {i}, \"hello\")"));
    }
    rows(&mut session, "alter table t analyze partition p0");
    for (i, id) in partition_ids(&mut session, "t").into_iter().enumerate() {
        let table = session.node().stats_table(id);
        if i == 0 {
            let table = table.expect("the analyzed partition");
            assert!(!table.hist_coll.pseudo);
            assert_eq!(table.hist_coll.column_count(), 3);
            assert_eq!(table.hist_coll.index_count(), 1);
        } else {
            assert!(
                table.as_ref().is_none_or(|table| table.hist_coll.pseudo),
                "partition {i}: count {:?} version {:?} columns {:?} meta {:?}",
                table.as_ref().map(|table| table.hist_coll.realtime_count),
                table.as_ref().map(|table| table.version),
                table.as_ref().map(|table| table.hist_coll.column_count()),
                displayed(rows(&mut session, "show stats_meta where table_name = 't'"))
            );
        }
    }
}

/// Go `TestExtractTopN`.
#[test]
fn test_extract_topn() {
    let (_stack, _users, mut session) = stack_and_session(402);
    rows(&mut session, "create database if not exists test_extract_topn");
    rows(&mut session, "use test_extract_topn");
    rows(&mut session, "create table test_extract_topn(a int primary key, b int, index index_b(b))");
    rows(&mut session, "set @@session.tidb_analyze_version=2");
    for i in 0..10 {
        rows(&mut session, &format!("insert into test_extract_topn values ({i}, {i})"));
    }
    for i in 0..10 {
        rows(&mut session, &format!("insert into test_extract_topn values ({}, 0)", i + 10));
    }
    rows(&mut session, "analyze table test_extract_topn");
    let id: i64 = displayed(rows(
        &mut session,
        "SELECT TIDB_TABLE_ID FROM information_schema.tables \
         WHERE table_schema = 'test_extract_topn' AND table_name = 'test_extract_topn'",
    ))[0][0]
        .parse()
        .unwrap();
    let table = session.node().stats_table(id).expect("analyzed");
    let column = table.hist_coll.get_column(2).expect("b");
    let topn = column.top_n.as_ref().expect("b's TopN");
    assert_eq!(topn.entries().len(), 10);
    assert_eq!(topn.entries()[0].count, 11);
    let index = table.hist_coll.get_index(1).expect("index_b");
    let topn = index.top_n.as_ref().expect("index_b's TopN");
    assert_eq!(topn.entries().len(), 10);
    assert_eq!(topn.entries()[0].count, 11);
    let mut want = vec!["test_extract_topn test_extract_topn  b 0 0 11".to_owned()];
    want.extend((1..10).map(|i| format!("test_extract_topn test_extract_topn  b 0 {i} 1")));
    want.push("test_extract_topn test_extract_topn  index_b 1 0 11".to_owned());
    want.extend((1..10).map(|i| format!("test_extract_topn test_extract_topn  index_b 1 {i} 1")));
    assert_eq!(
        joined(sorted(displayed(rows(&mut session, "show stats_topn where column_name in ('b', 'index_b')")))),
        want
    );
}

/// Go `TestAnalyzeFullSamplingOnIndexWithVirtualColumnOrPrefixColumn`.
#[test]
fn test_analyze_full_sampling_on_index_with_virtual_column_or_prefix_column() {
    let (_stack, _users, mut session) = stack_and_session(403);
    rows(&mut session, "create table sampling_index_virtual_col(a int, b int as (a+1), index idx(b))");
    rows(
        &mut session,
        "insert into sampling_index_virtual_col (a) values (1), (2), (null), (3), (4), (null), (5), (5), (5), (5)",
    );
    rows(&mut session, "set @@session.tidb_analyze_version = 2");
    rows(&mut session, "analyze table sampling_index_virtual_col with 1 topn");
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            "show stats_buckets where table_name = 'sampling_index_virtual_col' and column_name = 'idx'"
        ))),
        [
            "test sampling_index_virtual_col  idx 1 0 1 1 2 2 0",
            "test sampling_index_virtual_col  idx 1 1 2 1 3 3 0",
            "test sampling_index_virtual_col  idx 1 2 3 1 4 4 0",
            "test sampling_index_virtual_col  idx 1 3 4 1 5 5 0",
        ]
    );
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            "show stats_topn where table_name = 'sampling_index_virtual_col' and column_name = 'idx'"
        ))),
        ["test sampling_index_virtual_col  idx 1 6 4"]
    );
    let row = displayed(rows(
        &mut session,
        "show stats_histograms where db_name = \"test\" and table_name = \"sampling_index_virtual_col\"",
    ))
    .remove(0);
    // The NDV and the NULLs.
    assert_eq!((row[6].as_str(), row[7].as_str()), ("5", "2"));
    rows(&mut session, "create table sampling_index_prefix_col(a varchar(3), index idx(a(1)))");
    rows(&mut session, "insert into sampling_index_prefix_col (a) values ('aa'), ('ab'), ('ac'), ('bb')");
    rows(&mut session, "analyze table sampling_index_prefix_col with 1 topn");
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            "show stats_buckets where table_name = 'sampling_index_prefix_col' and column_name = 'idx'"
        ))),
        ["test sampling_index_prefix_col  idx 1 0 1 1 b b 0"]
    );
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            "show stats_topn where table_name = 'sampling_index_prefix_col' and column_name = 'idx'"
        ))),
        ["test sampling_index_prefix_col  idx 1 a 3"]
    );
}

/// Go `TestAdjustSampleRateNote`.
#[test]
fn test_adjust_sample_rate_note() {
    let (stack, _users, mut session) = stack_and_session(404);
    rows(&mut session, "create table t(a int, index index_a(a))");
    // Go `statstestutil.HandleNextDDLEventWithTxn`.
    drain_stats_ddl_events(&stack.factory, &mut session);
    let id = table_id_of(&mut session, "t");
    rows(&mut session, &format!("update mysql.stats_meta set count = 220000 where table_id={id}"));
    session.update_stats_cache().expect("statsHandle.Update");
    assert_eq!(displayed(rows(&mut session, "show stats_meta where table_name = 't'"))[0][5], "220000");
    rows(&mut session, "analyze table t");
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        ["Note 1105 Analyze use auto adjusted sample rate 0.500000 for table test.t, reason to use this rate is \"use min(1, 110000/220000) as the sample-rate=0.5\""]
    );
    rows(&mut session, "insert into t values(1),(1),(1)");
    rows(&mut session, "flush stats_delta *.*");
    session.update_stats_cache().expect("statsHandle.Update");
    assert_eq!(displayed(rows(&mut session, "show stats_meta where table_name = 't'"))[0][5], "3");
    rows(&mut session, "analyze table t");
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        ["Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.t, reason to use this rate is \"use min(1, 110000/3) as the sample-rate=1\""]
    );
}

/// Go `getApproximateTableCountFromStorage`'s `calcSampleRateByStorageCount`
/// (under its own package's path): PD answers, and its row count (one region,
/// so `count(*)`) is far ahead of the empty `stats_meta` (`statsCountFarBehindPD`).
#[test]
fn calc_sample_rate_by_storage_count_makes_pd_answer() {
    let (stack, _users, mut session) = stack_and_session(410);
    for table in ["no_pd", "with_pd"] {
        rows(&mut session, &format!("create table {table}(a int)"));
    }
    drain_stats_ddl_events(&stack.factory, &mut session);
    for table in ["no_pd", "with_pd"] {
        rows(&mut session, &format!("insert into {table} values (1), (2), (3)"));
    }
    session.update_stats_cache().expect("statsHandle.Update");
    rows(&mut session, "analyze table no_pd");
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        ["Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.no_pd, reason to use this rate is \"TiDB assumes that the table is empty and cannot get row count from PD, use sample-rate=1\""]
    );
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/internal/pdhelper/calcSampleRateByStorageCount",
        "return(1)",
    );
    rows(&mut session, "analyze table with_pd");
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        ["Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.with_pd, reason to use this rate is \"Row count in stats_meta is much smaller compared with the row count got by PD, use min(1, 150000/3) as the sample-rate=1\""]
    );
}

/// Go `TestIssue20874`.
#[test]
fn test_issue_20874() {
    let (_stack, _users, mut session) = stack_and_session(405);
    rows(&mut session, "delete from mysql.stats_histograms");
    rows(
        &mut session,
        "create table t (a char(10) collate utf8mb4_unicode_ci not null, b char(20) collate utf8mb4_general_ci not null, key idxa(a), key idxb(b))",
    );
    rows(&mut session, "insert into t values ('#', 'C'), ('$', 'c'), ('a', 'a')");
    rows(&mut session, "set @@tidb_analyze_version=2");
    rows(&mut session, "analyze table t");
    let mut topn = byte_rows(rows(&mut session, "show stats_topn where db_name = 'test' and table_name = 't'"));
    topn.sort();
    let want: Vec<Vec<u8>> = [
        b"test t  a 0 \x02\xd2 1".as_slice(),
        b"test t  a 0 \x0e\x0f 1",
        b"test t  a 0 \x0e3 1",
        b"test t  b 0 \x00A 1",
        b"test t  b 0 \x00C 2",
        b"test t  idxa 1 \x02\xd2 1",
        b"test t  idxa 1 \x0e\x0f 1",
        b"test t  idxa 1 \x0e3 1",
        b"test t  idxb 1 \x00A 1",
        b"test t  idxb 1 \x00C 2",
    ]
    .into_iter()
    .map(<[u8]>::to_vec)
    .collect();
    assert_eq!(topn, want);
    assert_eq!(
        joined(sorted(displayed(rows(
            &mut session,
            "select is_index, hist_id, distinct_count, null_count, tot_col_size, stats_ver, correlation from mysql.stats_histograms"
        )))),
        ["0 1 3 0 6 2 1", "0 2 2 0 6 2 -0.5", "1 1 3 0 6 2 0", "1 2 2 0 6 2 0"]
    );
}

/// Go `TestAnalyzeClusteredIndexPrimary`.
#[test]
fn test_analyze_clustered_index_primary() {
    let (_stack, _users, mut session) = stack_and_session(406);
    rows(&mut session, "create table t0(a varchar(20), primary key(a) clustered)");
    rows(&mut session, "create table t1(a varchar(20), primary key(a))");
    rows(&mut session, "insert into t0 values('1111')");
    rows(&mut session, "insert into t1 values('1111')");
    rows(&mut session, "set @@session.tidb_analyze_version = 2");
    rows(&mut session, "analyze table t0");
    rows(&mut session, "analyze table t1");
    // unique single column topN is not collected (max count = 1) #66221
    assert!(rows(&mut session, "show stats_topn").is_empty());
    assert_eq!(
        joined(sorted(displayed(rows(&mut session, "show stats_buckets")))),
        [
            "test t0  PRIMARY 1 0 1 1 1111 1111 0",
            "test t0  a 0 0 1 1 1111 1111 0",
            "test t1  PRIMARY 1 0 1 1 1111 1111 0",
            "test t1  a 0 0 1 1 1111 1111 0",
        ]
    );
}

/// Go `TestSmallTableAnalyzeV2`.
#[test]
fn test_small_table_analyze_v2() {
    const PD_HELPER: &str = "github.com/pingcap/tidb/pkg/executor/internal/pdhelper/";
    let _by_storage_count =
        tidb_failpoint::enable_for_test(&format!("{PD_HELPER}calcSampleRateByStorageCount"), "return(true)");
    let counts = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let counted = Arc::clone(&counts);
    let _counted = tidb_failpoint::enable_call_for_test(&format!("{PD_HELPER}afterCountTableRows"), move |value| {
        let (partition, count) = value.downcast_ref::<(String, i64)>().expect("a partition's count").clone();
        counted.lock().unwrap().insert(partition, count);
    });
    let _force_dynamic_prune =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", "return(true)");
    let (stack, _users, mut session) = stack_and_session(407);
    rows(&mut session, "set @@session.tidb_analyze_version = 2");
    rows(&mut session, "create table small_table_inject_pd(a int)");
    trigger_predicate_columns_collection(&stack, &mut session, "small_table_inject_pd", &["a"]);
    rows(&mut session, "insert into small_table_inject_pd values(1), (2), (3), (4), (5)");
    rows(&mut session, "analyze table small_table_inject_pd");
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        ["Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.small_table_inject_pd, reason to use this rate is \"use min(1, 110000/10000) as the sample-rate=1\""]
    );
    rows(
        &mut session,
        "create table small_table_inject_pd_with_partition(a int) partition by range(a) \
         (partition p0 values less than (5), partition p1 values less than (10), partition p2 values less than (15))",
    );
    rows(&mut session, "insert into small_table_inject_pd_with_partition values(1), (6), (11)");
    trigger_predicate_columns_collection(&stack, &mut session, "small_table_inject_pd_with_partition", &["a"]);
    rows(&mut session, "analyze table small_table_inject_pd_with_partition");
    assert_eq!(
        *counts.lock().unwrap(),
        [("", 5), ("p0", 1), ("p1", 1), ("p2", 1)].map(|(name, count)| (name.to_owned(), count)).into()
    );
    assert_eq!(
        joined(displayed(rows(&mut session, "show warnings"))),
        (0..3)
            .map(|p| format!(
                "Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.small_table_inject_pd_with_partition's partition p{p}, reason to use this rate is \"use min(1, 110000/10000) as the sample-rate=1\""
            ))
            .collect::<Vec<_>>()
    );
    let at = |rows: Vec<Vec<String>>, columns: &[usize]| -> Vec<Vec<String>> {
        sorted(rows.into_iter().map(|row| columns.iter().map(|&i| row[i].clone()).collect()).collect())
    };
    assert_eq!(
        at(
            displayed(rows(
                &mut session,
                "show column_stats_usage where db_name = 'test' and table_name = 'small_table_inject_pd_with_partition' and last_analyzed_at is not null"
            )),
            &[2, 3]
        ),
        [["global", "a"], ["p0", "a"], ["p1", "a"], ["p2", "a"]]
    );
    assert_eq!(
        at(
            displayed(rows(
                &mut session,
                "show stats_meta where db_name = 'test' and table_name = 'small_table_inject_pd_with_partition'"
            )),
            &[2, 4, 5]
        ),
        [["global", "0", "3"], ["p0", "0", "1"], ["p1", "0", "1"], ["p2", "0", "1"]]
    );
}

/// Go `TestAnalyzePartitionVerify`.
#[test]
fn test_analyze_partition_verify() {
    let (stack, _users, mut session) = stack_and_session(408);
    let mut sql = "create table t(a int,b varchar(100),c int,INDEX idx_c(c)) PARTITION BY RANGE ( a ) (".to_owned();
    for n in (100..1000).step_by(100) {
        sql += &format!("PARTITION p{n} VALUES LESS THAN ({n}),");
    }
    sql += "PARTITION p1000 VALUES LESS THAN MAXVALUE)";
    rows(&mut session, &sql);
    let mut insert = "insert into t (a,b,c) values(0, 'abc', 0)".to_owned();
    for i in 1..1000 {
        insert += &format!(" ,({i}, 'abc', {i})");
    }
    rows(&mut session, &insert);
    trigger_predicate_columns_collection(&stack, &mut session, "t", &["a", "b", "c"]);
    rows(&mut session, "analyze table t");
    let result = displayed(rows(&mut session, "show stats_histograms where Db_name='test'"));
    // 4 columns * 10 partitions + 4 global columns
    assert_eq!(result.len(), 4 + 4 * 10);
    for row in result {
        let want = match (row[2].as_str(), row[3].as_str()) {
            (_, "b") => "1",
            ("global", _) => "1000",
            _ => "100",
        };
        assert_eq!(row[6], want, "{row:?}");
    }
}

/// The version lookups of the storage handle in Go `TestLoadStats` and
/// `TestDynamicExpandMustForceAllColumns`.
#[test]
fn analyzed_stats_versions_agree_with_the_table_stats() {
    use tidb_stats_handle_storage::read::analyzed_stats_versions;
    use tidb_stats_handle_storage::stats_read_writer::new_analyze_storage;
    use tidb_stats_handle_types::stats_cache::{AnalyzeVersionChecker as _, PhysicalTableStatsGetter as _};
    let (stack, _users, mut session) = stack_and_session(2188);
    rows(
        &mut session,
        "create table t (a int, b int, key idx(b)) partition by range (a) \
         (partition p0 values less than (10), partition p1 values less than (20))",
    );
    rows(&mut session, "insert into t values (1, 1), (2, 2), (11, 1), (12, 2)");
    rows(&mut session, "analyze table t all columns");
    let table = stack.factory.catalog.get_latest().table_info_by_name("test", "t").expect("t").1.read().clone_like_go();
    let partitions = table.partition.as_ref().expect("partitions").read().definitions.snapshot();
    let ids: Vec<i64> = std::iter::once(table.id).chain(partitions.iter().map(|definition| definition.id)).collect();
    let last = ids[2];
    let pool = stack.factory.advanced_sys_session_pool();
    let stats_handle = stack.factory.stats_handle();
    let storage = new_analyze_storage(
        Arc::clone(stats_handle.pool()),
        Arc::clone(&stats_handle.analyze_handle().lease),
    );
    let versions = |ids: &[i64]| {
        let mut versions = HashMap::new();
        tidb_stats_handle_util::call_with_sctx(
            pool.as_ref(),
            |sctx| {
                versions = analyzed_stats_versions(sctx, ids)?;
                Ok(())
            },
            &[],
        )
        .expect("the versions");
        versions
    };
    assert_eq!(versions(&ids), ids.iter().map(|id| (*id, 2)).collect());
    assert!(storage.analyze_version_matches(&ids, 2).expect("a match"));

    // The version lookup must agree with the table stats when columns and
    // indexes have different versions.
    rows(&mut session, &format!("update mysql.stats_histograms set stats_ver = 1 where table_id = {last} and is_index = 0"));
    let stats = storage.get_physical_table_stats(last, &table, "test").expect("its stats");
    assert_eq!(i64::from(stats.hist_coll.stats_version), 2);
    assert_eq!(versions(&[last]), HashMap::from([(last, 2)]));

    // Only the last partition has v1 stats.
    rows(&mut session, &format!("update mysql.stats_histograms set stats_ver = 1 where table_id = {last}"));
    assert!(!storage.analyze_version_matches(&ids, 2).expect("another version"));
    assert!(storage.analyze_version_matches(&ids[..2], 2).expect("a match"));

    // Histogram rows alone do not give a table an analyzed version.
    rows(&mut session, &format!("delete from mysql.stats_meta where table_id = {last}"));
    assert!(versions(&[last]).is_empty());
    assert!(storage.analyze_version_matches(&ids, 2).expect("no version"));

    // Let BEGIN succeed, then fail the stats_meta read.
    let _timeout = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout",
        "1*off->1*return()",
    );
    let error = storage.analyze_version_matches(&ids, 2).expect_err("the read failed");
    assert!(error.message.contains("inject timeout error"), "{}", error.message);
}

/// Go `TestIssue55438`.
#[test]
fn test_issue_55438() {
    let (_stack, _users, mut session) = stack_and_session(409);
    rows(
        &mut session,
        "CREATE TABLE t0(c0 NUMERIC , c1 BIGINT UNSIGNED  AS ((CASE 0 WHEN false THEN 1358571571 ELSE TRIM(c0) END )));",
    );
    rows(&mut session, "CREATE INDEX i0 ON t0(c1);");
    rows(&mut session, "analyze table t0");
}

/// Go `TestIssue61609`: an ANALYZE with one sample of ten rows scales the
/// TopN count to the table.
#[test]
fn test_issue_61609() {
    let (stack, _users, mut session) = stack_and_session(410);
    rows(&mut session, "create table t (a int);");
    rows(&mut session, "insert into t values (0),(0),(0),(0),(0),(0),(0),(0),(0),(0);");
    rows(&mut session, "explain select * from t where a = 0");
    trigger_predicate_columns_collection(&stack, &mut session, "t", &["a"]);
    rows(&mut session, "analyze table t with 1 topn, 1 samples");
    rows(&mut session, "explain select * from t where a = 0");
    assert_eq!(
        joined(sorted(displayed(rows(&mut session, "show stats_topn where db_name = 'test' and table_name = 't'")))),
        ["test t  a 0 0 10"]
    );
}

/// Go `TestIssue66918`.
#[test]
fn test_issue_66918() {
    let (_stack, _users, mut session) = stack_and_session(411);
    rows(
        &mut session,
        "CREATE TABLE t (j JSON, g VARCHAR(255) GENERATED ALWAYS AS ((j->'$.v')) STORED, UNIQUE INDEX g_idx (g))",
    );
    rows(&mut session, "INSERT INTO t(j) VALUES ('{\"v\":1}'), ('{\"v\":2}')");
    rows(&mut session, "ANALYZE TABLE t");
    let id = table_id_of(&mut session, "t");
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            &format!("select is_index, stats_ver from mysql.stats_histograms where table_id = {id} order by is_index, hist_id")
        ))),
        ["0 2", "1 2"]
    );
    let table = session.node().stats_table(id).expect("analyzed");
    assert!(table.hist_coll.get_index(1).expect("g_idx").is_analyzed());
}

/// Go `TestNULLOnFullSampling` (`pkg/statistics`).
#[test]
fn test_null_on_full_sampling() {
    let (_stack, _users, mut session) = stack_and_session(412);
    rows(&mut session, "set @@session.tidb_analyze_version = 2;");
    rows(&mut session, "create table t(a int, index idx(a))");
    rows(&mut session, "insert into t values(1), (1), (1), (2), (2), (3), (4), (null), (null), (null)");
    rows(&mut session, "analyze table t with 2 topn");
    session.update_stats_cache().expect("statsHandle.Update");
    let id = table_id_of(&mut session, "t");
    let table = session.node().stats_table(id).expect("analyzed");
    // The null count is 3.
    table.hist_coll.for_each_column(|_, column| {
        assert_eq!(column.histogram.null_count, 3);
        false
    });
    // The topn and buckets contain no null values.
    assert_eq!(
        joined(displayed(rows(&mut session, "show stats_topn"))),
        ["test t  a 0 1 3", "test t  a 0 2 2", "test t  idx 1 1 3", "test t  idx 1 2 2"]
    );
    assert_eq!(
        joined(displayed(rows(&mut session, "show stats_buckets"))),
        [
            "test t  a 0 0 1 1 3 3 0",
            "test t  a 0 1 2 1 4 4 0",
            "test t  idx 1 0 1 1 3 3 0",
            "test t  idx 1 1 2 1 4 4 0",
        ]
    );
}

/// Go `TestSingleColumnIndexNDV` (`pkg/statistics`).
#[test]
fn test_single_column_index_ndv() {
    let (stack, _users, mut session) = stack_and_session(413);
    rows(
        &mut session,
        "create table t(a int, b int, c varchar(20), d varchar(20), index idx_a(a), index idx_b(b), index idx_c(c), index idx_d(d))",
    );
    // Go `statstestutil.HandleNextDDLEventWithTxn`.
    drain_stats_ddl_events(&stack.factory, &mut session);
    rows(&mut session, "insert into t values (1, 1, 'xxx', 'zzz'), (2, 2, 'yyy', 'zzz'), (1, 3, null, 'zzz')");
    for _ in 0..5 {
        rows(&mut session, "insert into t select * from t");
    }
    rows(&mut session, "analyze table t");
    let got: Vec<[String; 3]> =
        sorted(displayed(rows(&mut session, "show stats_histograms where db_name = 'test' and table_name = 't'")))
            .into_iter()
            .map(|row| [row[3].clone(), row[6].clone(), row[7].clone()])
            .collect();
    let want: Vec<[String; 3]> = [
        ["a", "2", "0"],
        ["b", "3", "0"],
        ["c", "2", "32"],
        ["d", "1", "0"],
        ["idx_a", "2", "0"],
        ["idx_b", "3", "0"],
        ["idx_c", "2", "32"],
        ["idx_d", "1", "0"],
    ]
    .into_iter()
    .map(|row| row.map(str::to_owned))
    .collect();
    assert_eq!(got, want);
}

/// Go `TestAnalyzePartitionStaticToDynamic`. Go's `h.SetLease(1)` only
/// paces the background reload; the bucket count is read through SQL.
#[test]
fn test_analyze_partition_static_to_dynamic() {
    let _force_dynamic_prune =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", "return(true)");
    let (stack, _users, mut session) = stack_and_session(409);
    rows(&mut session, "set @@session.tidb_analyze_version = 2");
    rows(&mut session, "set @@session.tidb_stats_load_sync_wait = 20000");
    rows(&mut session, "set @@session.tidb_skip_missing_partition_stats = 0");
    rows(
        &mut session,
        "CREATE TABLE t (a int, b int, c varchar(10), d int, primary key(a), index idx(b))
PARTITION BY RANGE ( a ) (
		PARTITION p0 VALUES LESS THAN (10),
		PARTITION p1 VALUES LESS THAN (20)
)",
    );
    rows(&mut session, "insert into t values (1,1,1,1),(2,1,2,2),(3,1,3,3),(4,1,4,4),(5,1,5,5),(6,1,6,6),(7,7,7,7),(8,8,8,8),(9,9,9,9)");
    rows(&mut session, "insert into t values (10,10,10,10),(11,11,11,11),(12,12,12,12),(13,13,13,13),(14,14,14,14)");
    trigger_predicate_columns_collection(&stack, &mut session, "t", &["a", "b", "c", "d"]);
    let table_id: i64 = displayed(rows(
        &mut session,
        "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema = 'test' AND table_name = 't'",
    ))[0][0]
        .parse()
        .expect("table id");
    let partitions = partition_ids(&mut session, "t");

    // generate old partition stats
    rows(&mut session, "set global tidb_persist_analyze_options = false");
    rows(&mut session, "set @@session.tidb_partition_prune_mode = 'static'");
    rows(&mut session, "analyze table t partition p0 columns a,c with 1 topn, 3 buckets");
    rows(&mut session, "select * from t where a > 1 and b > 1 and c > 1 and d > 1");
    assert_eq!(
        displayed(rows(
            &mut session,
            "show stats_buckets where db_name = 'test' and table_name = 't' and partition_name = 'p0' and column_name = 'c' and is_index = 0"
        ))
        .len(),
        3
    );

    let missing = "Warning 8244 Build global-level stats failed due to missing partition-level column stats: table `t` partition `p0` column `d`, please run analyze table to refresh columns of all partitions";
    let ignored = "Warning 1105 Ignore columns and options when analyze partition in dynamic mode";
    // analyze partition with existing stats of other partitions under dynamic
    rows(&mut session, "set @@session.tidb_partition_prune_mode = 'dynamic'");
    rows(&mut session, "analyze table t partition p1 columns a,b,d with 1 topn, 3 buckets");
    assert_eq!(
        joined(sorted(displayed(rows(&mut session, "show warnings")))),
        [
            "Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.t's partition p1, reason to use this rate is \"use min(1, 110000/10000) as the sample-rate=1\"",
            missing,
        ]
    );

    // analyze partition with existing table-level options and existing partition stats under dynamic
    rows(
        &mut session,
        &format!(
            "insert into mysql.analyze_options (table_id,sample_num,sample_rate,buckets,topn,column_choice,column_ids) values ({table_id},0,0,2,2,'DEFAULT','')"
        ),
    );
    rows(&mut session, "set global tidb_persist_analyze_options = true");
    rows(&mut session, "analyze table t partition p1 columns a,b,d with 1 topn, 3 buckets");
    let note = "Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.t's partition p1, reason to use this rate is \"use min(1, 110000/5) as the sample-rate=1\"";
    assert_eq!(joined(sorted(displayed(rows(&mut session, "show warnings")))), [note, ignored, missing]);

    // analyze partition with existing table-level & partition-level options and existing partition stats under dynamic
    rows(
        &mut session,
        &format!(
            "insert into mysql.analyze_options (table_id,sample_num,sample_rate,buckets,topn,column_choice,column_ids) values ({},0,0,1,1,'DEFAULT','')",
            partitions[1]
        ),
    );
    rows(&mut session, "analyze table t partition p1 columns a,b,d with 1 topn, 3 buckets");
    assert_eq!(joined(sorted(displayed(rows(&mut session, "show warnings")))), [note, ignored, missing]);
}

/// Go `dealErrPartitionColumnStatsMissing` names the table, partition and
/// column by `Name.L` (`FindColumnNameByID`), whatever case the DDL and the
/// statement use.
#[test]
fn global_stats_missing_column_warning_uses_lower_case_names() {
    let _force_dynamic_prune =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", "return(true)");
    let (stack, _users, mut session) = stack_and_session(410);
    rows(&mut session, "set @@session.tidb_skip_missing_partition_stats = 0");
    rows(
        &mut session,
        "CREATE TABLE MixedT (A int, B int, primary key(A)) PARTITION BY RANGE (A) (PARTITION P0 VALUES LESS THAN (10), PARTITION P1 VALUES LESS THAN (20))",
    );
    rows(&mut session, "insert into MixedT values (1,1),(11,11)");
    trigger_predicate_columns_collection(&stack, &mut session, "MixedT", &["A", "B"]);
    rows(&mut session, "set @@session.tidb_partition_prune_mode = 'static'");
    rows(&mut session, "analyze table MixedT partition P0 columns A");
    rows(&mut session, "set @@session.tidb_partition_prune_mode = 'dynamic'");
    rows(&mut session, "analyze table MixedT partition P1 columns A,B");
    let warnings = joined(displayed(rows(&mut session, "show warnings")));
    // Go's order: the planner's warning, the builder's note, then the
    // executor's global-stats warning.
    let kinds = warnings.iter().map(|warning| warning.split(' ').take(2).collect::<Vec<_>>().join(" ")).collect::<Vec<_>>();
    assert_eq!(kinds, ["Warning 1105", "Note 1105", "Warning 8244"], "{warnings:?}");
    assert_eq!(
        warnings[2],
        "Warning 8244 Build global-level stats failed due to missing partition-level column stats: table `mixedt` partition `p0` column `b`, please run analyze table to refresh columns of all partitions"
    );
}

/// Runs `sql`, which fails for a panic, and checks that Go's line names it;
/// `counted` says the panic counts under `metrics.LabelAnalyze`.
fn analyze_panics(session: &mut Session, sql: &str, line: &str, recover: &str, counted: bool) {
    let panics = || tidb_metrics::panic::PANIC_TOTAL.with_label_values(&["analyze"]).get();
    let (before, logged) = (panics(), super::sql_kit::Logged::new());
    session.node_conn().execute_write(sql).expect_err(line);
    let lines = logged.lines(line);
    assert!(!lines.is_empty(), "{line}: {}", logged.0.string());
    assert!(lines[0].contains(&format!("[recover={recover}] [stack=")), "{lines:?}");
    assert_eq!(panics() > before, counted, "{line}");
}

const PANIC_TABLE: &str = "create table tbl_2 ( col_20 decimal default 84232 , col_21 tinyint not null , col_22 int default 80814394 , col_23 mediumint default -8036687 not null , col_24 smallint default 9185 not null , col_25 tinyint unsigned default 65 , col_26 char(115) default 'ZyfroRODMbNDRZnPNRW' not null , col_27 bigint not null , col_28 tinyint not null , col_29 char(130) default 'UMApsVgzHblmY' , primary key idx_14 ( col_28,col_22 ) , unique key idx_15 ( col_24,col_22 ) , key idx_16 ( col_21,col_20,col_24,col_25,col_27,col_28,col_26,col_29 ) , key idx_17 ( col_24,col_25 ) , unique key idx_18 ( col_25,col_23,col_29,col_27,col_26,col_22 ) , key idx_19 ( col_25,col_22,col_26,col_23 ) , unique key idx_20 ( col_22,col_24,col_28,col_29,col_26,col_20 ) , key idx_21 ( col_25,col_24,col_26,col_29,col_27,col_22,col_28 ) )";

/// Go `TestPanicInHandleResultErrorWithSingleGoroutine` (panictest).
#[test]
fn test_panic_in_handle_result_error_with_single_goroutine() {
    let (_stack, _users, mut session) = stack_and_session(411);
    rows(&mut session, PANIC_TABLE);
    rows(&mut session, "insert ignore into tbl_2 values ( 942,33,-1915007317,3408149,-3699,193,'Trywdis',1876334369465184864,115,null );");
    let _panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/handleResultsErrorSingleThreadPanic",
        r#"panic("TestPanicInHandleResultErrorWithSingleGoroutine")"#,
    );
    let recover = "\"failpoint panic: TestPanicInHandleResultErrorWithSingleGoroutine\"";
    analyze_panics(&mut session, "analyze table tbl_2;", "analyze save stats panic", recover, false);
}

/// Go `TestPanicInHandleAnalyzeWorkerPanic` (panictest).
#[test]
fn test_panic_in_handle_analyze_worker_panic() {
    let (_stack, _users, mut session) = stack_and_session(412);
    rows(&mut session, &format!("{PANIC_TABLE} partition by range ( col_22 ) ( partition p0 values less than (-1938341588), partition p1 values less than (-1727506184), partition p2 values less than (-1700184882), partition p3 values less than (-1596142809), partition p4 values less than (445165686) );"));
    for values in [
        "( 942,33,-1915007317,3408149,-3699,193,'Trywdis',1876334369465184864,115,null )",
        "( null,55,-388460319,-2292918,10130,162,'UqjDlYvdcNY',4872802276956896607,-51,'ORBQjnumcXP' )",
        "( 42,-19,-9677826,-1168338,16904,79,'TzOqH',8173610791128879419,65,'lNLcvOZDcRzWvDO' )",
        "( 2,26,369867543,-6773303,-24953,41,'BvbdrKTNtvBgsjjnxt',5996954963897924308,-95,'wRJYPBahkIGDfz' )",
        "( 6896,3,444460824,-2070971,-13095,167,'MvWNKbaOcnVuIrtbT',6968339995987739471,-5,'zWipNBxGeVmso' )",
        "( 58761,112,-1535034546,-5837390,-14204,157,'',-8319786912755096816,15,'WBjsozfBfrPPHmKv' )",
        "( 84923,113,-973946646,406140,25040,51,'THQdwkQvppWZnULm',5469507709881346105,94,'oGNmoxLLgHkdyDCT' )",
        "( 0,-104,-488745187,-1941015,-2646,39,'jyKxfs',-5307175470406648836,46,'KZpfjFounVgFeRPa' )",
        "( 4,97,2105289255,1034363,28385,192,'',4429378142102752351,8,'jOk' )",
    ] {
        rows(&mut session, &format!("insert ignore into tbl_2 values {values};"));
    }
    let _panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/handleAnalyzeWorkerPanic",
        r#"panic("TestPanicInHandleAnalyzeWorkerPanic")"#,
    );
    let recover = "\"failpoint panic: TestPanicInHandleAnalyzeWorkerPanic\"";
    analyze_panics(&mut session, "analyze table tbl_2;", "analyze worker panicked", recover, true);
}

/// Go `TestAnalyzeSamplingWorkPanic`.
#[test]
fn test_analyze_sampling_work_panic() {
    let (_stack, _users, mut session) = stack_and_session(413);
    rows(&mut session, "set @@session.tidb_analyze_version = 2");
    rows(&mut session, "set @@tidb_build_stats_concurrency = 4");
    rows(&mut session, "create table t(a int, index idx(a))");
    rows(&mut session, "insert into t values(1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12)");
    rows(&mut session, "split table t between (-9223372036854775808) and (9223372036854775807) regions 12");
    {
        let _panic = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/mockAnalyzeSamplingBuildWorkerPanic",
            "return(1)",
        );
        let recover = "\"failpoint triggered\"";
        analyze_panics(&mut session, "analyze table t", "analyze subBuildWorker panicked", recover, true);
    }
    let _panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mockAnalyzeSamplingMergeWorkerPanic",
        "return(1)",
    );
    analyze_panics(&mut session, "analyze table t", "analyze worker panicked", "\"failpoint triggered\"", true);
}

/// Go `TestFailedAnalyzeRequestV2`.
#[test]
fn test_failed_analyze_request_v2() {
    let (_stack, _users, mut session) = stack_and_session(414);
    rows(&mut session, "set @@tidb_analyze_version = 2");
    rows(
        &mut session,
        "create table t(
		a int,
		b varchar(20),
		index idx_b (b(3)) global
	) partition by hash(a) partitions 2",
    );
    rows(&mut session, "insert into t values (1, 'abc'), (2, 'abd')");
    let _fail = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/buildStatsFromResult", "return(true)");
    let logged = super::sql_kit::Logged::new();
    let error = session.node_conn().execute_write("analyze table t index idx_b").expect_err("the index request fails");
    assert_eq!(error.message, "mock buildStatsFromResult error");
    let lines = logged.lines("receive error when saving analyze results");
    assert_eq!(lines.len(), 1, "{}", logged.0.string());
    assert!(lines[0].contains("[error=\"mock buildStatsFromResult error\"]"), "{lines:?}");
    assert_eq!(logged.lines("save analyze results in single-thread").len(), 1);
}

/// Go `buildSubIndexJobForSpecialIndex`: an index over a virtual column
/// takes its NDV from TiKV in a job of its own, `analyze ndv for index`,
/// after the column task's (captured from a Go server).
#[test]
fn special_index_ndv_has_its_own_analyze_job() {
    let (_stack, _users, mut session) = stack_and_session(415);
    rows(&mut session, "create table a2 (a int, b json, c int as (a+1), key(c))");
    rows(&mut session, "insert into a2(a,b) values (1,'{}'),(2,'[]')");
    rows(&mut session, "analyze table a2");
    assert_eq!(
        joined(displayed(rows(
            &mut session,
            "select job_info from mysql.analyze_jobs where table_schema = 'test' and table_name = 'a2' order by id"
        ))),
        [
            "analyze table all indexes, columns a, c with 256 buckets, 100 topn, 1 samplerate",
            "analyze ndv for index c"
        ]
    );
}

/// Go `TestAutoAnalyzeAwareGlobalVariableChange`: auto analyze follows
/// `@@global.tidb_enable_analyze_snapshot`, reading at the snapshot it was
/// built at (`injectAnalyzeSnapshot`) and keeping the count / modify count
/// changes made while it ran (`injectBaseCount`, `injectBaseModifyCount`).
#[test]
fn test_auto_analyze_aware_global_variable_change() {
    let (mut stack, _users, mut tk) = stack_and_session(2993);
    start_dist_task_loop(&mut stack);
    assert_eq!(displayed(rows(&mut tk, "select @@global.tidb_enable_analyze_snapshot")), [["0"]]);
    // We want to test that HandleAutoAnalyze is aware of setting @@global.tidb_enable_analyze_snapshot to 1 and reads data from snapshot.
    rows(&mut tk, "set @@global.tidb_enable_analyze_snapshot = 1");
    rows(&mut tk, "set @@global.tidb_analyze_version = 2");
    rows(&mut tk, "create table t(a int)");
    trigger_predicate_columns_collection(&stack, &mut tk, "t", &["a"]);
    drain_stats_ddl_events(&stack.factory, &mut tk);
    let tid = table_id_of(&mut tk, "t");
    rows(&mut tk, "insert into t values(1),(2),(3)");
    rows(&mut tk, "flush stats_delta *.*");
    tk.update_stats_cache().expect("statsHandle.Update");
    rows(&mut tk, "analyze table t");
    let meta = format!("select count, modify_count from mysql.stats_meta where table_id = {tid}");
    assert_eq!(displayed(rows(&mut tk, &meta)), [["3", "0"]]);

    let original_min_cnt = tidb_stats::AUTO_ANALYZE_MIN_CNT.swap(0, std::sync::atomic::Ordering::SeqCst);
    let original_ratio = displayed(rows(&mut tk, "select @@global.tidb_auto_analyze_ratio"))[0][0].clone();
    rows(&mut tk, "set global tidb_auto_analyze_ratio = 0.001");

    rows(&mut tk, "begin");
    let start_ts = displayed(rows(&mut tk, "select @@tidb_current_ts"))[0][0].clone();
    rows(&mut tk, "commit");
    rows(&mut tk, "insert into t values(4),(5),(6)");
    rows(&mut tk, "flush stats_delta *.*");
    tk.update_stats_cache().expect("statsHandle.Update");

    // Simulate that the analyze would start before and finish after the second insert.
    {
        let _snapshot = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/injectAnalyzeSnapshot",
            &format!("return({start_ts})"),
        );
        let _count = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/injectBaseCount", "return(3)");
        let _modify =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/injectBaseModifyCount", "return(0)");
        assert!(stack.factory.handle_auto_analyze(Duration::ZERO));
        // Check the count / modify_count changes during the analyze are not lost.
        assert_eq!(displayed(rows(&mut tk, &meta)), [["6", "3"]]);
        // Check the histogram is correct for the snapshot analyze.
        assert_eq!(
            displayed(rows(&mut tk, &format!("select distinct_count from mysql.stats_histograms where table_id = {tid}"))),
            [["3"]]
        );
    }
    tidb_stats::AUTO_ANALYZE_MIN_CNT.store(original_min_cnt, std::sync::atomic::Ordering::SeqCst);
    rows(&mut tk, &format!("set global tidb_auto_analyze_ratio = {original_ratio}"));
}

/// Go `TestAutoAnalyzeHandlesEmptyExistenceMapInCache` (128073829d4): stats
/// loaded before the DDL event wrote the column records carry an empty
/// existence map; the auto-analyze table size falls back to the row count
/// (for a table and a partitioned one) instead of asserting a column count.
#[test]
fn test_auto_analyze_handles_empty_existence_map_in_cache() {
    let (mut stack, _users, mut tk) = stack_and_session(2994);
    start_dist_task_loop(&mut stack);
    rows(&mut tk, "create table t(a int, b int)");
    rows(&mut tk, "create table tp(a int, b int) partition by hash(a) partitions 2");
    rows(&mut tk, "insert into t values (1,1),(2,2)");
    rows(&mut tk, "insert into tp values (1,1),(2,2)");
    // Make sure the count and modify count are updated.
    rows(&mut tk, "flush stats_delta *.*");

    // The stats objects exist in memory with an initialized but empty
    // existence map: no DDL event was handled, so mysql.histograms is empty.
    tk.update_stats_cache().expect("statsHandle.Update");
    for name in ["t", "tp"] {
        let id = table_id_of(&mut tk, name);
        let stats = tk.stats_table_for_test(id).expect("the table is in the stats cache");
        let existence = stats.existence_map.as_ref().expect("an existence map").read().unwrap();
        assert!(existence.is_empty(), "{name}");
    }
    let original_min_cnt = tidb_stats::AUTO_ANALYZE_MIN_CNT.swap(0, std::sync::atomic::Ordering::SeqCst);
    assert!(stack.factory.handle_auto_analyze(Duration::ZERO));
    tidb_stats::AUTO_ANALYZE_MIN_CNT.store(original_min_cnt, std::sync::atomic::Ordering::SeqCst);
}

/// Go `pkg/executor/analyze_test.go` `TestAnalyzeBuildsRequest`: the
/// full-sampling request (`analyzeColumnsRequestBuilt`) is one unordered
/// request at `tidb_analyze_distsql_scan_concurrency`, batched by
/// `tidb_analyze_store_batch_size` (not `tidb_store_batch_size`), and covers
/// both halves of an unsigned handle.
#[test]
fn test_analyze_builds_request() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let (_stack, _users, mut session) = stack_and_session(409);
    assert_eq!(displayed(rows(&mut session, "select @@tidb_analyze_store_batch_size")), [["4"]]);
    rows(&mut session, "set @@tidb_analyze_store_batch_size = 9");
    assert_eq!(displayed(rows(&mut session, "select @@tidb_analyze_store_batch_size")), [["8"]]);
    rows(&mut session, "set @@tidb_analyze_store_batch_size = 4");

    let request_count = Arc::new(AtomicI64::new(0));
    let last_request = Arc::new(tidb_goruntime::sync::Mutex::new(None::<tidb_kv::KvRequestMetadata>));
    let (count, last) = (Arc::clone(&request_count), Arc::clone(&last_request));
    let _built = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/analyzeColumnsRequestBuilt",
        move |arg| {
            let request = arg.downcast_mut::<tidb_kv::KvRequestMetadata>().expect("the built request");
            *last.lock().unwrap() = Some(request.clone());
            count.fetch_add(1, Ordering::SeqCst);
        },
    );

    rows(&mut session, "set @@tidb_analyze_distsql_scan_concurrency = 6");
    rows(&mut session, "set @@tidb_store_batch_size = 8");
    rows(&mut session, "create table tu(a bigint unsigned primary key)");
    rows(&mut session, "insert into tu values (9223372036854775807), (9223372036854775808)");
    rows(&mut session, "analyze table tu with 1 samplerate, 0 topn, 2 buckets");
    assert_eq!(request_count.load(Ordering::SeqCst), 1);
    {
        let request = last_request.lock().unwrap();
        let request = request.as_ref().expect("a request");
        assert!(!request.keep_order);
        assert!(request.allow_batch_task_data_merge);
        assert!(request.execute_batch_tasks_serially);
        assert_eq!(request.concurrency, 6);
        assert_eq!(request.store_batch_size, 4);
    }
    let bounds: std::collections::HashSet<String> = displayed(rows(
        &mut session,
        "show stats_buckets where db_name = 'test' and table_name = 'tu' and column_name = 'a' and is_index = 0",
    ))
    .into_iter()
    .flat_map(|row| [row[8].clone(), row[9].clone()])
    .collect();
    assert!(bounds.contains("9223372036854775807"), "{bounds:?}");
    assert!(bounds.contains("9223372036854775808"), "{bounds:?}");

    // An empty unsigned half must not stop the request before its signed
    // range. Zero disables Analyze store batching without changing the
    // generic setting.
    rows(&mut session, "set @@tidb_analyze_store_batch_size = 0");
    rows(&mut session, "truncate table tu");
    rows(&mut session, "insert into tu values (1)");
    rows(&mut session, "analyze table tu with 1 samplerate, 0 topn, 2 buckets");
    assert_eq!(request_count.load(Ordering::SeqCst), 2);
    {
        let request = last_request.lock().unwrap();
        let request = request.as_ref().expect("a request");
        assert!(!request.allow_batch_task_data_merge);
        assert!(!request.execute_batch_tasks_serially);
        assert_eq!(request.store_batch_size, 0);
    }
    let meta = displayed(rows(&mut session, "show stats_meta where db_name = 'test' and table_name = 'tu'"));
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0][5], "1");
}

/// Go `TestIssue54969` (`executor/issues`): ANALYZE ... ALL COLUMNS over a
/// range-partitioned table whose rows span thirty split regions completes.
#[test]
fn analyze_all_columns_over_split_partitions_completes_like_go() {
    let (_stack, _users, mut session) = stack_and_session(54969);
    rows(&mut session, "create table t (id int auto_increment, c char(120), primary key(id))");
    rows(&mut session, "insert into t (c) values ('abc'), ('def'), ('ghi'), ('jkl')");
    for _ in 0..6 {
        rows(&mut session, "insert into t (c) select (c) from t");
    }
    rows(&mut session, "split table t between (0) and (40960) regions 30");
    rows(&mut session, "analyze table t");
    rows(&mut session, "create table pt (id int primary key auto_increment, val int) partition by range (id) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200), PARTITION p3 VALUES LESS THAN (300), PARTITION p4 VALUES LESS THAN (400), PARTITION p5 VALUES LESS THAN (500), PARTITION p6 VALUES LESS THAN (600), PARTITION p7 VALUES LESS THAN (700))");
    rows(&mut session, "insert into pt (val) values (123),(456),(789),(1112)");
    for _ in 0..6 {
        rows(&mut session, "insert into pt (val) select (val) from pt");
    }
    rows(&mut session, "split table pt between (0) and (40960) regions 30");
    rows(&mut session, "analyze table pt all columns");
}

/// Go `TestCleanupPredicateColumns` (`statistics/handle/usage`), with Go
/// master's stale-table-info half (48db2c32147): the cleanup keeps the
/// usage of a column added after the table info was read, and that table
/// info does not return the column.
#[test]
fn test_cleanup_predicate_columns() {
    let (stack, _users, mut session) = stack_and_session(7301);
    rows(&mut session, "create table t (a int, b int)");
    rows(&mut session, "insert into t values (1, 1), (2, 2), (3, 3)");
    rows(&mut session, "select * from t where a > 1");
    rows(&mut session, "select * from t where b > 1");
    stack.factory.stats_handle().usage().dump_col_stats_usage_to_kv().expect("predicate-column usage dump");
    assert_eq!(rows(&mut session, "select * from mysql.column_stats_usage").len(), 2);
    rows(&mut session, "alter table t drop column b");
    let table_info = || {
        stack
            .factory
            .catalog
            .get_latest()
            .table_info_by_name("test", "t")
            .expect("t")
            .1
            .read()
            .clone_like_go()
    };
    let service = stack.factory.stats_handle().analyze_handle();
    let stale = table_info();
    let columns = service.get_predicate_columns(&stale).expect("predicate columns");
    assert_eq!(columns.len(), 1);
    rows(&mut session, "alter table t add column c int");
    rows(&mut session, "select * from t where c > 1");
    stack.factory.stats_handle().usage().dump_col_stats_usage_to_kv().expect("predicate-column usage dump");
    let first = stale.columns.iter_deref().next().expect("column a").read().id;
    assert_eq!(service.get_predicate_columns(&stale).expect("predicate columns"), [first]);
    assert_eq!(
        displayed(rows(
            &mut session,
            &format!("select count(*) from mysql.column_stats_usage where table_id = {}", stale.id),
        )),
        [["2"]]
    );
}

/// Go `TestAnalyzeNDVRate` (f40ad1d845c). This parser has no `WITH DEFAULT
/// <option>` (e73d535e340), so the two resets clear the saved option row
/// directly.
#[test]
fn test_analyze_ndv_rate() {
    let (_stack, _users, mut tk) = stack_and_session(7302);
    rows(&mut tk, "create table ndv (a int primary key, b int, key idx(b)) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))");
    rows(&mut tk, "insert into ndv values (1,1),(2,2),(11,1),(12,2)");
    let last_rate = |tk: &mut Session, partition: &str| {
        joined(displayed(rows(
            tk,
            &format!("select job_info from mysql.analyze_jobs where table_name='ndv' and partition_name='{partition}' order by id desc limit 1"),
        )))
        .join("")
    };
    // NDVRATE must be in (0, 1] and cover SAMPLERATE (Go TestAnalyzeTableWithOptions).
    for rate in ["0", "1.01"] {
        tk_err(&mut tk, &format!("analyze table ndv with {rate} NDVRATE"), "Value of analyze option NDVRATE should not larger than 1.000000, and should be greater than 0");
    }
    tk_err(&mut tk, "analyze table ndv with 0.1 NDVRATE, 0.2 SAMPLERATE", "0.1 NDVRATE must not be smaller than 0.2 SAMPLERATE, because TopN and histograms sample only the rows selected for NDV");
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 0");
    tk_err(&mut tk, "analyze table ndv with 0.1 NDVRATE", "sampled NDV is disabled because tidb_analyze_sampled_ndv_threshold is 0");

    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 1");
    // The mock server is a legacy peer: a sampled request gets full-input
    // results. The SAMPLERATE keeps the tiny partitions from raising the rate.
    rows(&mut tk, "analyze table ndv with 0.1 NDVRATE, 0.1 SAMPLERATE");
    assert_eq!(
        displayed(rows(&mut tk, "select count(*) from mysql.analyze_jobs where table_name='ndv' and job_info like '%0.1 ndvrate%'")),
        [["2"]]
    );
    assert_eq!(displayed(rows(&mut tk, "select count(*) from mysql.stats_fm_sketch where left(value,1)=x'00'")), [["0"]]);
    // Go: `analyze table ndv with default NDVRATE`.
    rows(&mut tk, "update mysql.analyze_options set ndv_rate=-1 where table_id=(select tidb_table_id from information_schema.tables where table_name='ndv')");
    // Partitions choose their rates independently, and a statement that
    // names partitions ignores NDVRATE in dynamic mode.
    rows(&mut tk, "insert into ndv values (3,3),(4,4)");
    rows(&mut tk, "analyze table ndv partition p0, p1 with 0.2 NDVRATE");
    assert!(last_rate(&mut tk, "p0").contains("0.25 ndvrate"), "{}", last_rate(&mut tk, "p0"));
    assert!(last_rate(&mut tk, "p1").contains("0.5 ndvrate"), "{}", last_rate(&mut tk, "p1"));

    // The rate falls with the row count until it reaches 0.05 at 20 times
    // the threshold.
    rows(&mut tk, "create table ndv_large (a int)");
    rows(&mut tk, "insert into ndv_large values (1)");
    rows(&mut tk, "analyze table ndv_large with 0.01 samplerate");
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 500000000");
    let last_job = |tk: &mut Session| {
        joined(displayed(rows(tk, "select job_info from mysql.analyze_jobs where table_name='ndv_large' order by id desc limit 1"))).join("")
    };
    for (count, rate) in [("500000000", ""), ("2000000000", "0.25 ndvrate"), ("40000000000", "0.05 ndvrate")] {
        let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/injectBaseCount", &format!("return({count})"));
        rows(&mut tk, "analyze table ndv_large");
        let job = last_job(&mut tk);
        if rate.is_empty() {
            assert!(!job.contains("ndvrate"), "{job}");
        } else {
            assert!(job.contains(rate), "{count}: {job}");
        }
    }
    // The NDV rate covers the rows that TopN and histograms sample.
    let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/injectBaseCount", "return(40000000000)");
    rows(&mut tk, "analyze table ndv_large with 0.001 NDVRATE");
    let warnings = joined(displayed(rows(&mut tk, "show warnings"))).join("\n");
    assert!(warnings.contains("Analyze raised the NDV rate from 0.001 to 0.01 for table test.ndv_large"), "{warnings}");
    assert!(last_job(&mut tk).contains("0.01 samplerate, 0.01 ndvrate"), "{}", last_job(&mut tk));
    // Go: `analyze table ndv_large with default SAMPLERATE`.
    rows(&mut tk, "update mysql.analyze_options set sample_rate=-1 where table_id=(select tidb_table_id from information_schema.tables where table_name='ndv_large')");
    rows(&mut tk, "analyze table ndv_large");
    let warnings = joined(displayed(rows(&mut tk, "show warnings"))).join("\n");
    assert!(warnings.contains("Analyze raised the NDV rate from 0.001 to 1 for table test.ndv_large"), "{warnings}");
    assert!(!warnings.contains("NDVRATE is not used"), "{warnings}");
    assert!(last_job(&mut tk).contains(", 1 ndvrate"), "{}", last_job(&mut tk));
    rows(&mut tk, "analyze table ndv_large with 0.0001 NDVRATE, 5000000 SAMPLES");
    let warnings = joined(displayed(rows(&mut tk, "show warnings"))).join("\n");
    assert!(warnings.contains("Analyze raised the NDV rate from 0.0001 to 0.000125 for table test.ndv_large"), "{warnings}");
    assert!(last_job(&mut tk).contains("0.000125 ndvrate"), "{}", last_job(&mut tk));
    drop(_guard);
    // A rate of 1 already covers 5000000 samples of 2e6 rows.
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 1000000");
    let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/injectBaseCount", "return(2000000)");
    rows(&mut tk, "analyze table ndv_large with 1 NDVRATE, 5000000 SAMPLES");
    assert!(!joined(displayed(rows(&mut tk, "show warnings"))).join("\n").contains("raised the NDV rate"));
    assert!(!last_job(&mut tk).contains("ndvrate"), "{}", last_job(&mut tk));

    // Go TestAnalyzeTableWithOptions: the warning when no table passes the
    // threshold, and locked partitions are left out first.
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 2");
    drop(_guard);
    rows(&mut tk, "create table ndv_locked (a int) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))");
    rows(&mut tk, "insert into ndv_locked values (1),(2),(3),(11)");
    rows(&mut tk, "analyze table ndv_locked");
    rows(&mut tk, "lock stats ndv_locked partition p0");
    rows(&mut tk, "analyze table ndv_locked with 0.1 NDVRATE");
    let warnings = joined(displayed(rows(&mut tk, "show warnings"))).join("\n");
    assert!(warnings.contains("NDVRATE is not used because no table or partition has more rows than tidb_analyze_sampled_ndv_threshold(2)"), "{warnings}");
}

fn tk_err(tk: &mut Session, sql: &str, want: &str) {
    let (_, message) = query_error(tk, sql);
    assert!(message.contains(want), "{sql}: {message}");
}

/// Go `analyze_saved_options_test.go`'s NDVRATE case (f40ad1d845c): NDVRATE
/// persists like SAMPLERATE, and an option the statement does not set saves
/// the column DEFAULT (gorun-master: `0|-1|0|-1|DEFAULT||-1`).
#[test]
fn test_analyze_saved_ndv_rate() {
    let (_stack, _users, mut tk) = stack_and_session(7303);
    rows(&mut tk, "set global tidb_persist_analyze_options = 1");
    rows(&mut tk, "create table t (a int)");
    rows(&mut tk, "insert into t values (1),(2)");
    let saved = |tk: &mut Session| {
        joined(displayed(rows(
            tk,
            "select sample_num,sample_rate,buckets,topn,column_choice,column_ids,ndv_rate from mysql.analyze_options \
             where table_id=(select tidb_table_id from information_schema.tables where table_name='t')",
        )))
    };
    rows(&mut tk, "analyze table t");
    assert_eq!(saved(&mut tk), ["0 -1 0 -1 DEFAULT  -1"]);
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 1");
    let last_run_sampled =
        "select job_info like '%0.5 ndvrate%' from mysql.analyze_jobs where table_name = 't' order by id desc limit 1";
    rows(&mut tk, "analyze table t with 0.5 NDVRATE, 0.5 SAMPLERATE");
    assert_eq!(saved(&mut tk), ["0 0.5 0 -1 DEFAULT  0.5"]);
    rows(&mut tk, "analyze table t");
    assert_eq!(displayed(rows(&mut tk, last_run_sampled)), [["1"]]);
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 0");
    rows(&mut tk, "analyze table t");
    assert_eq!(displayed(rows(&mut tk, last_run_sampled)), [["0"]]);
    assert_eq!(saved(&mut tk), ["0 0.5 0 -1 DEFAULT  0.5"]);
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 1");
    rows(&mut tk, "analyze table t with 1 NDVRATE");
    assert_eq!(saved(&mut tk), ["0 0.5 0 -1 DEFAULT  1"]);
}

/// The buckets and the TopN values saved for one column of a table or
/// partition.
fn column_stats_sizes(tk: &mut Session, table_id: i64, column_id: i64) -> [usize; 2] {
    ["stats_buckets", "stats_top_n"].map(|table| {
        let sql =
            format!("select count(*) from mysql.{table} where table_id={table_id} and is_index=0 and hist_id={column_id}");
        displayed(rows(tk, &sql))[0][0].parse().expect("a count")
    })
}

/// Go `TestAnalyzeWithDefaultResetsSavedOptions` (e73d535e34): `WITH DEFAULT
/// option` clears the saved option, so later runs follow the default again.
#[test]
fn test_analyze_with_default_resets_saved_options() {
    let (_stack, _users, mut tk) = stack_and_session(7304);
    rows(&mut tk, "set global tidb_persist_analyze_options = true");
    rows(&mut tk, "create table t(a int, b int, c int, primary key(a), key idx(b))");
    rows(
        &mut tk,
        "insert into t values (1,1,1),(2,1,2),(3,1,3),(4,2,4),(5,2,5),(6,2,6),(7,3,7),(8,3,8),(9,3,9),\
         (10,10,10),(11,11,11),(12,12,12)",
    );
    let id = table_id_of(&mut tk, "t");
    // Runs the statement and returns the saved options, and whether the run
    // noted an adaptive sample rate.
    let analyze = |tk: &mut Session, sql: &str| {
        rows(tk, sql);
        let adaptive = joined(displayed(rows(tk, "show warnings")))
            .iter()
            .any(|warning| warning.contains("auto adjusted sample rate"));
        let saved = joined(displayed(rows(
            tk,
            &format!("select sample_num,sample_rate,buckets,topn,column_choice from mysql.analyze_options where table_id={id}"),
        )));
        (saved.join("\n"), adaptive)
    };
    let expect = |tk: &mut Session, sql: &str, saved: &str, adaptive: bool| {
        assert_eq!(analyze(tk, sql), (saved.to_owned(), adaptive), "{sql}");
    };

    // 100000 samples cover every row, so the sample is deterministic.
    expect(&mut tk, "analyze table t all columns with 2 buckets, 1 topn, 100000 samples", "100000 -1 2 1 ALL", false);
    assert_eq!(column_stats_sizes(&mut tk, id, 1)[0], 2);
    assert_eq!(column_stats_sizes(&mut tk, id, 2)[1], 1);

    // Only the bucket option is reset.
    expect(&mut tk, "analyze table t with default buckets", "100000 -1 0 1 ALL", false);
    assert!(column_stats_sizes(&mut tk, id, 1)[0] > 2);
    rows(&mut tk, "set global tidb_analyze_default_num_buckets = 3");
    expect(&mut tk, "analyze table t", "100000 -1 0 1 ALL", false);
    assert_eq!(column_stats_sizes(&mut tk, id, 1)[0], 3);

    // TOPN 0 is a value that turns TopN off, not a reset.
    expect(&mut tk, "analyze table t with 0 topn", "100000 -1 0 0 ALL", false);
    assert_eq!(column_stats_sizes(&mut tk, id, 2)[1], 0);
    expect(&mut tk, "analyze table t", "100000 -1 0 0 ALL", false);
    assert_eq!(column_stats_sizes(&mut tk, id, 2)[1], 0);
    expect(&mut tk, "analyze table t with default topn", "100000 -1 0 -1 ALL", false);
    assert!(column_stats_sizes(&mut tk, id, 2)[1] > 1);

    // From a sample number to a sample rate, then to an adaptive one.
    expect(&mut tk, "analyze table t with default samples, 1 samplerate", "0 1 0 -1 ALL", false);
    expect(&mut tk, "analyze table t with default samplerate", "0 -1 0 -1 ALL", true);
    expect(&mut tk, "analyze table t", "0 -1 0 -1 ALL", true);

    // NDVRATE resets like SAMPLERATE.
    rows(&mut tk, "set global tidb_analyze_sampled_ndv_threshold = 1");
    let ndv_rate = format!("select ndv_rate from mysql.analyze_options where table_id = {id}");
    rows(&mut tk, "analyze table t with 0.5 NDVRATE, 0.5 SAMPLERATE");
    assert_eq!(displayed(rows(&mut tk, &ndv_rate)), [["0.5"]]);
    rows(&mut tk, "analyze table t with default NDVRATE, default SAMPLERATE");
    assert_eq!(displayed(rows(&mut tk, &ndv_rate)), [["-1"]]);

    // Without saved options DEFAULT is this run's default, and the row an
    // earlier run saved stays.
    expect(&mut tk, "analyze table t all columns with 2 buckets", "0 -1 2 -1 ALL", true);
    rows(&mut tk, "set global tidb_persist_analyze_options = false");
    expect(&mut tk, "analyze table t all columns with default buckets", "0 -1 2 -1 ALL", true);
    assert_eq!(column_stats_sizes(&mut tk, id, 1)[0], 3);
}

/// Go `TestAnalyzeWithDefaultResetsPartitionOptions` (e73d535e34): a
/// partition's reset drops that partition's saved value, and a whole table's
/// reset clears the table's and every partition's.
#[test]
fn test_analyze_with_default_resets_partition_options() {
    let (_stack, _users, mut tk) = stack_and_session(7305);
    rows(&mut tk, "set global tidb_persist_analyze_options = true");
    rows(&mut tk, "set @@session.tidb_partition_prune_mode = 'static'");
    rows(
        &mut tk,
        "create table t (a int, b int, primary key(a), key idx(b)) partition by range (a) (\
         partition p0 values less than (10), partition p1 values less than (20))",
    );
    rows(
        &mut tk,
        "insert into t values (1,1),(2,1),(3,1),(4,2),(5,2),(6,2),(7,7),(8,8),(9,9),(10,10),(11,11),(12,12),(13,13),(14,14)",
    );
    let id = table_id_of(&mut tk, "t");
    let partitions = partition_ids(&mut tk, "t");
    let (p0, p1) = (partitions[0], partitions[1]);
    let saved = |tk: &mut Session, id: i64| {
        joined(displayed(rows(tk, &format!("select buckets,topn from mysql.analyze_options where table_id = {id}"))))
            .join("\n")
    };
    let p0_buckets = |tk: &mut Session| column_stats_sizes(tk, p0, 1)[0];

    rows(&mut tk, "analyze table t with 2 buckets, 1 topn");
    assert_eq!([id, p0, p1].map(|id| saved(&mut tk, id)), ["2 1"; 3]);
    assert_eq!(p0_buckets(&mut tk), 2);
    rows(&mut tk, "analyze table t partition p0 with 3 buckets");
    assert_eq!([id, p0, p1].map(|id| saved(&mut tk, id)), ["2 1", "3 1", "2 1"]);
    assert_eq!(p0_buckets(&mut tk), 3);

    // The partition follows the table's saved value again.
    rows(&mut tk, "analyze table t partition p0 with default buckets");
    assert_eq!([id, p0, p1].map(|id| saved(&mut tk, id)), ["2 1"; 3]);
    assert_eq!(p0_buckets(&mut tk), 2);

    rows(&mut tk, "analyze table t with default buckets");
    assert_eq!([id, p0, p1].map(|id| saved(&mut tk, id)), ["0 1"; 3]);
    assert!(p0_buckets(&mut tk) > 3);

    // Without a table's value the partition falls back to the default.
    rows(&mut tk, "analyze table t partition p0 with 3 buckets");
    assert_eq!(saved(&mut tk, p0), "3 1");
    assert_eq!(p0_buckets(&mut tk), 3);
    rows(&mut tk, "analyze table t partition p0 with default buckets");
    assert_eq!([id, p0].map(|id| saved(&mut tk, id)), ["0 1"; 2]);
    assert!(p0_buckets(&mut tk) > 3);

    // Dynamic pruning ignores a partition's DEFAULT like its other options.
    rows(&mut tk, "set @@session.tidb_partition_prune_mode = 'dynamic'");
    rows(&mut tk, "analyze table t partition p0 with default topn");
    let warnings = joined(displayed(rows(&mut tk, "show warnings"))).join("\n");
    assert!(warnings.contains("Ignore columns and options when analyze partition in dynamic mode"), "{warnings}");
    assert_eq!(saved(&mut tk, id), "0 1");

    // A whole table's DEFAULT clears the partitions' rows there too, or they
    // would apply again under static pruning.
    rows(&mut tk, "set @@session.tidb_partition_prune_mode = 'static'");
    rows(&mut tk, "analyze table t partition p0 with 3 buckets");
    assert_eq!(saved(&mut tk, p0), "3 1");
    rows(&mut tk, "set @@session.tidb_partition_prune_mode = 'dynamic'");
    rows(&mut tk, "analyze table t with default buckets");
    assert_eq!([id, p0].map(|id| saved(&mut tk, id)), ["0 1"; 2]);
    rows(&mut tk, "set @@session.tidb_partition_prune_mode = 'static'");
    rows(&mut tk, "analyze table t partition p0");
    assert!(p0_buckets(&mut tk) > 3);
}

/// Go `checkAnalyzeStatus`.
fn check_analyze_status(tk: &mut Session, job_info: &str, status: &str, fail_reason: &str, comment: &str) {
    let query = "show analyze status where table_schema = 'test' and table_name = 't' and partition_name = ''";
    let jobs = displayed(rows(tk, query));
    assert_eq!(jobs.len(), 1, "{comment}");
    assert_eq!([&jobs[0][3], &jobs[0][7], &jobs[0][8]], [job_info, status, fail_reason], "{comment}");
}

/// The shared body of Go `testKillAutoAnalyze` and
/// `TestKillAutoAnalyzeIndex`: `change` makes the analyzed table need another
/// analyze, whose job is `job_info`, and the analyze is killed while its job
/// is pending, runs or has finished.
fn kill_auto_analyze(connection: u64, change: &[&str], job_info: &str) {
    let (mut stack, _users, mut tk) = stack_and_session(connection);
    start_dist_task_loop(&mut stack);
    let original_min_cnt = tidb_stats::AUTO_ANALYZE_MIN_CNT.swap(0, std::sync::atomic::Ordering::SeqCst);
    rows(&mut tk, "set @@tidb_analyze_version = 2");
    rows(&mut tk, "create table t (a int, b int)");
    drain_stats_ddl_events(&stack.factory, &mut tk);
    rows(&mut tk, "insert into t values (1,2), (3,4)");
    trigger_predicate_columns_collection(&stack, &mut tk, "t", &["a", "b"]);
    rows(&mut tk, "flush stats_delta *.*");
    rows(&mut tk, "analyze table t");
    for statement in change {
        rows(&mut tk, statement);
    }
    drain_stats_ddl_events(&stack.factory, &mut tk);
    tk.update_stats_cache().expect("statsHandle.Update");
    let tid = table_id_of(&mut tk, "t");
    let version = |tk: &mut Session| tk.stats_table_for_test(tid).expect("the table is in the stats cache").version;
    let last_version = version(&mut tk);
    rows(&mut tk, "set global tidb_auto_analyze_start_time='00:00 +0000'");
    rows(&mut tk, "set global tidb_auto_analyze_end_time='23:59 +0000'");
    // kill auto analyze when it is pending/running/finished
    for (status, failpoint) in [
        ("pending", "mockKillPendingAnalyzeJob"),
        ("running", "mockKillRunningV2AnalyzeJob"),
        ("finished", "mockKillFinishedAnalyzeJob"),
    ] {
        let comment = format!("kill {status} analyze job");
        rows(&mut tk, "delete from mysql.analyze_jobs");
        let _kill = tidb_failpoint::enable_for_test(&format!("github.com/pingcap/tidb/pkg/executor/{failpoint}"), "return");
        let _slow =
            (status != "finished").then(|| tidb_failpoint::enable_for_test(MOCK_SLOW_ANALYZE, "return"));
        assert!(stack.factory.handle_auto_analyze(Duration::ZERO), "{comment}");
        tk.update_stats_cache().expect("statsHandle.Update");
        let current_version = version(&mut tk);
        if status == "finished" {
            // If we kill a finished job, after kill command the status is still finished and the table stats are updated.
            check_analyze_status(&mut tk, job_info, "finished", "NULL", &comment);
            assert!(current_version > last_version, "{comment}");
        } else {
            // The start_time may or may not be recorded before the job is killed.
            check_analyze_status(
                &mut tk,
                job_info,
                "failed",
                "[executor:1317]Query execution was interrupted",
                &comment,
            );
            assert_eq!(current_version, last_version, "{comment}");
        }
    }
    tidb_stats::AUTO_ANALYZE_MIN_CNT.store(original_min_cnt, std::sync::atomic::Ordering::SeqCst);
}

/// Go `TestKillAutoAnalyze`.
#[test]
fn test_kill_auto_analyze() {
    kill_auto_analyze(
        2306,
        &["insert into t values (5,6), (7,8), (9, 10)", "flush stats_delta *.*"],
        "auto analyze table all columns with 256 buckets, 100 topn, 1 samplerate",
    );
}

/// Go `TestKillAutoAnalyzeIndex`.
#[test]
fn test_kill_auto_analyze_index() {
    kill_auto_analyze(
        2307,
        &["alter table t add index idx(b)"],
        // V2 analyze collects full stats even when only indexes are specified.
        "auto analyze table all indexes, all columns with 256 buckets, 100 topn, 1 samplerate",
    );
}

/// Go `collectStatsDeltaFlushObjectsForAnalyze` flushes the whole table --
/// itself and every partition -- before the analyze of one partition, which
/// keeps them flushed even when it fails.
#[test]
fn analyzing_a_partition_flushes_the_whole_table_first() {
    let (stack, _users, mut tk) = stack_and_session(2308);
    rows(
        &mut tk,
        "create table t (a int) partition by range (a) \
         (partition p0 values less than (10), partition p1 values less than (20))",
    );
    drain_stats_ddl_events(&stack.factory, &mut tk);
    rows(&mut tk, "insert into t values (1), (2), (11)");
    let snapshot_ts = tk.node_conn().node.fresh_timestamp_for_test().expect("a timestamp");
    let stmt = tidb_parser::parse("analyze table t partition p0").expect("the statement parses");
    let conn = tk.node_conn();
    let compiled = conn.session.compile_statement(&stmt).expect("the statement plans");
    let Some(tidb_planner::common_plans::Plan::Analyze(plan)) = compiled.as_ref().and_then(|compiled| compiled.plan())
    else {
        panic!("the statement plans an Analyze")
    };
    let sctx = conn.session.analyze_session(snapshot_ts);
    conn.session.routed_statement_memory().sql_killer().send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    tidb_executor::analyze::exec::AnalyzeExec::run_analyze_statements(&mut *conn.session, plan, None, &sctx)
        .expect_err("the analyze is killed");
    conn.session.routed_statement_memory().sql_killer().reset();
    drop(conn);
    let ids = [vec![table_id_of(&mut tk, "t")], partition_ids(&mut tk, "t")].concat();
    for (id, count) in ids.into_iter().zip(["3", "2", "1"]) {
        assert_eq!(
            displayed(rows(&mut tk, &format!("select count, modify_count from mysql.stats_meta where table_id = {id}"))),
            [[count, count]]
        );
    }
}

/// Go `TestKillAnalyzeBeforeResultIsConsumed` kills an analyze whose worker has
/// already sent its result, before the result handler reads it. The handler
/// stops on the kill without reading, and the job must still end as failed
/// instead of running.
#[test]
fn test_kill_analyze_before_result_is_consumed() {
    let (stack, _users, mut tk) = stack_and_session(2309);
    rows(&mut tk, "create table t_kill_unconsumed (a int, b int)");
    rows(&mut tk, "insert into t_kill_unconsumed values (1,2), (3,4)");

    let paused = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/handleResultsErrorSingleThreadPanic",
        "pause",
    );
    let (sent, result_sent) = tidb_goruntime::chan::bounded(1);
    let _sent = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/analyzeResultSent",
        move |_| {
            let _ = sent.try_send(());
        },
    );
    let mut tk_analyze = stack.factory.open_session(session_context(2310)).expect("session opens");
    rows(&mut tk_analyze, "use test");
    let killer = Arc::clone(tk_analyze.session_memory.sql_killer());
    let done = std::thread::spawn(move || {
        tk_analyze.node_conn().execute_write("analyze table t_kill_unconsumed").map(drop)
    });

    // Kill once the worker's result is buffered and the handler is still paused.
    result_sent.recv_timeout(Duration::from_secs(10)).expect("analyze worker did not send its result");
    killer.send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    drop(paused);

    let error = done.join().unwrap().expect_err("the analyze was killed");
    assert!(error.message.contains("Query execution was interrupted"), "{error:?}");
    assert_eq!(
        displayed(rows(&mut tk, "select state, fail_reason from mysql.analyze_jobs where table_name = 't_kill_unconsumed'")),
        [["failed", "[executor:1317]Query execution was interrupted"]]
    );
}

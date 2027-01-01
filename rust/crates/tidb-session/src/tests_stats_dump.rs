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

//! Go `pkg/statistics/handle/storage/dump_test.go`: statistics dumped to
//! JSON and loaded back.

use std::sync::{Arc, Mutex};

use prost::Message;
use tidb_gocontext::Context;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::table_info::TableInfo;
use tidb_stats::fmsketch_codec::decode_fm_sketch;
use tidb_stats::Table;
use tidb_stats_handle_internal::require_table_equal;
use tidb_stats_handle_storage::json::table_stats_from_json;
use tidb_stats_handle_storage::stats_read_writer::{self, LoadStatsFunc, TestLoadStatsErr};
use tidb_stats_util::{JsonColumn, JsonTable, TIDB_GLOBAL_STATS};
use tidb_terror::MysqlError;

use crate::testkit::TestKit;
use crate::tests_statistics_handle::{table_info, Handle};

/// Go `h.Storage().DumpStatsToJSON("test", tableInfo, nil, true)`.
fn dump_stats_to_json(tk: &mut TestKit, table: &TableInfo) -> Option<JsonTable> {
    let domain = tk.session().domain_handle().unwrap();
    domain.dump_stats_to_json("test", table, true).unwrap()
}

/// Go `getStatsJSON(t, dom, "test", tableName)`.
fn get_stats_json(tk: &mut TestKit, table: &str) -> JsonTable {
    let is = tk.info_schema();
    Handle::of_domain(tk).update(&is).unwrap();
    dump_stats_to_json(tk, &table_info(&is, table)).unwrap()
}

/// Go `h.Storage().LoadStatsFromJSON(ctx, is, jsonTbl, concurrency)`.
fn load_stats_with(ctx: &Context, h: &Handle, is: &SessionExtendedInfoSchema, json: &JsonTable, concurrency: usize) -> Result<(), MysqlError> {
    stats_read_writer::load_stats_from_json_no_update(ctx, &h.pool, h.lease, is, json, concurrency)?;
    h.update(is).map_err(|error| MysqlError::of_cause(&*error))
}

fn load_stats(h: &Handle, is: &SessionExtendedInfoSchema, json: &JsonTable) -> Result<(), MysqlError> {
    load_stats_with(&Context::background(), h, is, json, 0)
}

/// Removes every statistics row, and Go `h.ClearForTest()`.
fn clear_stats(tk: &mut TestKit, h: &Handle) {
    for table in ["stats_meta", "stats_histograms", "stats_buckets", "stats_fm_sketch", "column_stats_usage"] {
        tk.must_exec(&format!("delete from mysql.{table}"));
    }
    h.cache.clear();
}

/// What the client reads back of the dumped text.
fn through_text(json: &JsonTable) -> JsonTable {
    serde_json::from_str(&serde_json::to_string(json).unwrap()).unwrap()
}

fn partition_ids(table: &TableInfo) -> Vec<i64> {
    table.get_partition_info().unwrap().read().definitions.snapshot().iter().map(|def| def.id).collect()
}

fn partition<'a>(json: &'a JsonTable, name: &str) -> Option<&'a JsonTable> {
    json.partitions.as_ref()?.get(name)?.as_ref()
}

fn five_thousand_rows() -> String {
    (0..5000).map(|i| format!("({i})")).collect::<Vec<_>>().join(",")
}

/// Go `TestConversion`.
#[test]
fn test_conversion() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    tk.must_exec("create index c on t(a,b)");
    tk.must_exec("insert into t(a,b) values (3, 1),(2, 1),(1, 10)");
    tk.must_exec("analyze table t");
    tk.must_exec("insert into t(a,b) values (1, 1),(3, 1),(5, 10)");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    tk.must_exec("flush stats_delta *.*");
    h.update(&is).unwrap();

    let info = table_info(&is, "t");
    let json = dump_stats_to_json(&mut tk, &info).unwrap();
    let load_tbl = table_stats_from_json(&info, info.id, &json).unwrap();
    let tbl = h.loaded(info.id).unwrap();
    require_table_equal(&load_tbl, &tbl);

    tk.must_exec("drop table t");
    clear_stats(&mut tk, &h);
    std::thread::scope(|scope| {
        scope.spawn(|| h.update(&is).unwrap());
        load_stats(&h, &is, &json).unwrap();
    });
    require_table_equal(&h.loaded(info.id).unwrap(), &tbl);
}

/// Go `TestDumpGlobalStats`.
#[test]
fn test_dump_global_stats() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("set @@tidb_partition_prune_mode = 'static'");
    tk.must_exec("create table t (a int, key(a)) partition by hash(a) partitions 2");
    tk.must_exec("insert into t values (1), (2)");
    tk.must_exec("analyze table t");
    let items = |json: &JsonTable| {
        let count = |items: &Option<std::collections::BTreeMap<String, Option<JsonColumn>>>| items.as_ref().map_or(0, |items| items.len());
        (count(&json.columns), count(&json.indices))
    };

    // Static partition analyze should not generate global histograms. The
    // pre-analyze stats-delta flush may still create a global stats_meta entry.
    let stats = get_stats_json(&mut tk, "t");
    assert!(partition(&stats, "p0").is_some() && partition(&stats, "p1").is_some());
    if let Some(global) = partition(&stats, TIDB_GLOBAL_STATS) {
        assert_eq!(items(global), (0, 0));
    }

    // global-stats is existed
    tk.must_exec("set @@tidb_partition_prune_mode = 'dynamic'");
    tk.must_exec("analyze table t");
    let stats = get_stats_json(&mut tk, "t");
    assert!(partition(&stats, "p0").is_some() && partition(&stats, "p1").is_some());
    assert_eq!(items(partition(&stats, TIDB_GLOBAL_STATS).unwrap()), (1, 1));
}

/// Go `TestLoadGlobalStats`.
#[test]
fn test_load_global_stats() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("set @@tidb_partition_prune_mode = 'dynamic'");
    tk.must_exec("create table t (a int, key(a)) partition by hash(a) partitions 2");
    tk.must_exec("insert into t values (1), (2)");
    tk.must_exec("analyze table t");
    let global_stats = get_stats_json(&mut tk, "t");

    let h = Handle::of_domain(&mut tk);
    clear_stats(&mut tk, &h);
    assert_eq!(get_stats_json(&mut tk, "t").partitions.unwrap().len(), 0);

    // load global-stats back
    load_stats(&h, &tk.info_schema(), &global_stats).unwrap();
    let loaded = get_stats_json(&mut tk, "t").partitions.unwrap();
    assert_eq!(loaded.into_keys().collect::<Vec<_>>(), ["global", "p0", "p1"]);
}

/// Go `TestLastStatsHistUpdateVersionAfterLoadStats`.
#[test]
fn test_last_stats_hist_update_version_after_load_stats() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("create table t (a int, key(a))");
    tk.must_exec("insert into t values (1), (2)");
    tk.must_exec("analyze table t");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    let id = table_info(&is, "t").id;
    let origin = h.loaded(id).unwrap().last_stats_hist_version;
    assert!(origin > 0);

    let json = get_stats_json(&mut tk, "t");
    h.cache.clear();
    load_stats(&h, &is, &json).unwrap();
    h.update(&is).unwrap();
    assert!(h.loaded(id).unwrap().last_stats_hist_version > origin);
}

/// Go `sampledFMSketch`: a saved FM sketch of 10 rows, of which `selected`
/// were sampled for NDV and 3 are NULL, with the given singleton hashes.
fn sampled_fm_sketch(selected: i64, hashes: &[u64]) -> Vec<u8> {
    let wire = tidb_proto::tipb::RowSampleCollector {
        count: Some(10),
        ndv_sample_count: Some(selected),
        null_counts: vec![3],
        fm_sketch: vec![tidb_proto::tipb::FmSketch { hashset: hashes.to_vec(), ..Default::default() }],
        ..Default::default()
    }
    .encode_to_vec();
    [&[0, 1], wire.as_slice()].concat()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Go `TestLoadPartitionStats`.
#[test]
fn test_load_partition_stats() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("set @@tidb_partition_prune_mode = 'dynamic'");
    tk.must_exec("create table t (a int, key(a)) partition by hash(a) partitions 8");
    tk.must_exec(&format!("insert into t values {}", five_thousand_rows()));
    tk.must_exec("analyze table t");

    let is = tk.info_schema();
    let info = table_info(&is, "t");
    let ids = partition_ids(&info);
    let h = Handle::of_domain(&mut tk);
    // A sampled sketch is dumped in its saved binary form, which older readers reject.
    let sampled = sampled_fm_sketch(3, &[1, 2]);
    tk.must_exec(&format!("update mysql.stats_fm_sketch set value = x'{}' where table_id = {}", hex(&sampled), ids[0]));
    let mut json = through_text(&dump_stats_to_json(&mut tk, &info).unwrap());
    let column = serde_json::to_value(partition(&json, "p0").unwrap().columns.as_ref().unwrap()["a"].as_ref().unwrap()).unwrap();
    assert!(column["fm_sketch"].is_string(), "{column}");
    let origin: Vec<Arc<Table>> = ids.iter().map(|id| h.loaded(*id).unwrap()).collect();
    let origin_global = h.loaded(info.id).unwrap();

    clear_stats(&mut tk, &h);
    assert_eq!(get_stats_json(&mut tk, "t").partitions.unwrap().len(), 0);

    // A sketch of an unknown format fails the load.
    let p1_sketch = |json: &mut JsonTable, sketch: Option<Vec<u8>>| {
        let p1 = json.partitions.as_mut().unwrap().get_mut("p1").unwrap().as_mut().unwrap();
        p1.columns.as_mut().unwrap().get_mut("a").unwrap().as_mut().unwrap().sampled_fm_sketch = sketch;
    };
    let mut unknown = sampled.clone();
    unknown[1] = 2;
    p1_sketch(&mut json, Some(unknown));
    load_stats(&h, &is, &json).unwrap_err();
    p1_sketch(&mut json, None);

    // load stats back
    load_stats(&h, &is, &json).unwrap();
    // A later global merge needs the partition FM sketches of the column and the index.
    tk.must_query("select count(*) from mysql.stats_fm_sketch").check(["16"]);
    let want = decode_fm_sketch(Some(&sampled)).unwrap();
    let loaded = tk.must_query(&format!("select hex(value) from mysql.stats_fm_sketch where table_id = {}", ids[0]));
    assert_eq!(loaded.len(), 2);
    for row in loaded.rows() {
        let value: Vec<u8> = (0..row[0].len()).step_by(2).map(|at| u8::from_str_radix(&row[0][at..at + 2], 16).unwrap()).collect();
        assert_eq!(decode_fm_sketch(Some(&value)).unwrap(), want);
    }

    // compare
    for (id, origin) in ids.iter().zip(&origin) {
        require_table_equal(origin, &h.loaded(*id).unwrap());
    }
    require_table_equal(&origin_global, &h.loaded(info.id).unwrap());

    tk.must_exec("analyze table t partition p0");
    let global = h.loaded(info.id).unwrap();
    let ndv = |table: &Table| {
        (table.hist_coll.get_column(1).unwrap().histogram.ndv, table.hist_coll.get_index(1).unwrap().histogram.ndv)
    };
    assert_eq!(ndv(&origin_global), ndv(&global));

    // Dumps without sketches must not retain sketches from different statistics.
    for partition in json.partitions.as_mut().unwrap().values_mut().flatten() {
        let columns = partition.columns.iter_mut().chain(partition.indices.iter_mut());
        for item in columns.flat_map(|items| items.values_mut()).flatten() {
            item.fm_sketch = None;
            item.sampled_fm_sketch = None;
        }
    }
    load_stats(&h, &is, &json).unwrap();
    tk.must_query("select count(*) from mysql.stats_fm_sketch").check(["0"]);
}

/// Go `TestLoadStatsFMSketchConcurrentAnalyze`.
#[test]
fn test_load_stats_fm_sketch_concurrent_analyze() {
    for is_index in [0, 1] {
        let mut tk = TestKit::new();
        tk.must_exec("create table t (a int, key(a)) partition by range(a) (partition p0 values less than (10), partition p1 values less than (maxvalue))");
        tk.must_exec("insert into t values (1), (2), (11), (12)");
        tk.must_exec("analyze table t with 0 topn");
        let is = tk.info_schema();
        let info = table_info(&is, "t");
        let partition_id = partition_ids(&info)[0];
        let h = Handle::of_domain(&mut tk);
        let json = dump_stats_to_json(&mut tk, &info).unwrap();
        tk.must_exec("insert into t values (3)");

        let analyzer = Mutex::new(tk.new_tk());
        let _after = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/statistics/handle/storage/afterSaveColOrIdxStatsToStorage",
            move |arg| {
                if arg.downcast_ref::<(i64, i64)>() == Some(&(partition_id, is_index)) {
                    // Force ANALYZE to commit after the loaded histogram, before loading can save any later sketches.
                    if let Ok(mut tk) = analyzer.try_lock() {
                        tk.must_exec("analyze table t partition p0 with 0 topn");
                    }
                }
            },
        );
        load_stats_with(&Context::background(), &h, &is, &json, 1).unwrap();
        let stats = h.cache.table_stats_from_storage(&h.pool, h.lease, &info, partition_id, true, 0).unwrap().unwrap();
        let (ndv, sketch) = if is_index == 1 {
            let index = stats.hist_coll.get_index(1).unwrap();
            (index.histogram.ndv, index.fm_sketch.as_ref().map(|sketch| sketch.ndv()))
        } else {
            let column = stats.hist_coll.get_column(1).unwrap();
            (column.histogram.ndv, column.fm_sketch.as_ref().map(|sketch| sketch.ndv()))
        };
        assert_eq!((ndv, sketch), (3, Some(3)), "is_index={is_index}");
    }
}

/// Go `TestLoadPredicateColumns`.
#[test]
fn test_load_predicate_columns() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int, b int, c int, primary key(a), index idx(b))");
    tk.must_exec("insert into t values (1, 2, 3), (2, 3, 4), (3, 4, 5)");
    tk.must_exec("select * from t where b = 1");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    h.update(&is).unwrap();
    tk.session().domain_handle().unwrap().stats_handle().usage().dump_col_stats_usage_to_kv().unwrap();
    tk.must_exec("analyze table t predicate columns");
    let json = dump_stats_to_json(&mut tk, &table_info(&is, "t")).unwrap();

    clear_stats(&mut tk, &h);
    // load stats back
    load_stats(&h, &is, &json).unwrap();

    // check column stats usage
    let rows = tk.must_query("select column_id, last_used_at is null, last_analyzed_at is null from mysql.column_stats_usage order by column_id");
    // Column 1 hasn't been used since last analyze.
    rows.check(["1 1 0", "2 0 0"]);
}

/// Go `TestLoadPartitionStatsErrPanic`: a worker's error, and its panic, is
/// the load's error.
#[test]
fn test_load_partition_stats_err_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec("set @@tidb_partition_prune_mode = 'dynamic'");
    tk.must_exec("create table t (a int, key(a)) partition by hash(a) partitions 8");
    tk.must_exec(&format!("insert into t values {}", five_thousand_rows()));
    tk.must_exec("analyze table t");
    let is = tk.info_schema();
    let json = dump_stats_to_json(&mut tk, &table_info(&is, "t")).unwrap();
    let h = Handle::of_domain(&mut tk);
    let load = |test: LoadStatsFunc| {
        let ctx = Context::with_value::<TestLoadStatsErr, LoadStatsFunc>(&Context::background(), test);
        load_stats_with(&ctx, &h, &is, &json, 0).unwrap_err().to_string()
    };
    let error = load(Box::new(|_, _, _| Err(MysqlError::unknown("ERROR"))));
    assert!(error.contains("ERROR"), "{error}");
    // recover panic as an error
    let error = load(Box::new(|_, _, _| panic!("PANIC")));
    assert!(error.contains("PANIC"), "{error}");
}

const FOUR_RANGES: &str = "PARTITION BY RANGE ( a ) (
    PARTITION p0 VALUES LESS THAN (6),
    PARTITION p1 VALUES LESS THAN (11),
    PARTITION p2 VALUES LESS THAN (16),
    PARTITION p3 VALUES LESS THAN (21)
)";

/// Go `TestDumpPartitions`.
#[test]
fn test_dump_partitions() {
    let mut tk = TestKit::new();
    tk.must_exec(&format!("CREATE TABLE t (a int, b int, primary key(a), index idx(b)) {FOUR_RANGES}"));
    for i in 1..21 {
        tk.must_exec(&format!("insert into t values ({i}, {i})"));
    }
    tk.must_exec("analyze table t");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    h.update(&is).unwrap();
    let info = table_info(&is, "t");
    let json = dump_stats_to_json(&mut tk, &info).unwrap();
    let ids = partition_ids(&info);
    let origin: Vec<Arc<Table>> = ids.iter().map(|id| h.loaded(*id).unwrap()).collect();

    clear_stats(&mut tk, &h);
    load_stats(&h, &is, &json).unwrap();
    for (id, origin) in ids.iter().zip(&origin) {
        require_table_equal(origin, &h.loaded(*id).unwrap());
    }
}

/// Go `TestDumpAlteredTable`.
#[test]
fn test_dump_altered_table() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t(a int, b int)");
    tk.must_exec("analyze table t");
    tk.must_exec("alter table t drop column a");
    let info = table_info(&tk.info_schema(), "t");
    dump_stats_to_json(&mut tk, &info).unwrap();
}

/// Go `TestDumpPseudoColumns`.
#[test]
fn test_dump_pseudo_columns() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t(a int, b int, index idx(a))");
    // Force adding an pseudo tables in stats cache.
    tk.must_query("select * from t");
    tk.must_exec("analyze table t index idx");
    let info = table_info(&tk.info_schema(), "t");
    dump_stats_to_json(&mut tk, &info).unwrap();
}

/// The common body of Go `TestDumpVer2Stats` and `TestLoadStatsForNewCollation`.
fn dumped_statistics_load_unchanged(create: &str, insert: &str) {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_analyze_version = 2");
    tk.must_exec(create);
    tk.must_exec(insert);
    // mark column stats as needed
    tk.must_exec("select * from t where a = 3");
    tk.must_exec("select * from t where b = 'bbb'");
    tk.must_exec("alter table t add index single(a)");
    tk.must_exec("alter table t add index multi(a, b)");
    tk.must_exec("analyze table t with 2 topn");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    let info = table_info(&is, "t");

    let storage_tbl = h.cache.table_stats_from_storage(&h.pool, h.lease, &info, info.id, false, 0).unwrap().unwrap();
    let json = through_text(&dump_stats_to_json(&mut tk, &info).unwrap());
    let load_tbl = table_stats_from_json(&info, info.id, &json).unwrap();
    // A table read from storage, dumped into JSON text and read back keeps unchanged.
    require_table_equal(&load_tbl, &storage_tbl);
    // It is the same as the one in stats cache.
    require_table_equal(&load_tbl, &h.loaded(info.id).unwrap());

    load_stats(&h, &is, &json).unwrap();
    h.update(&is).unwrap();
    // After the JSON is loaded into storage and the cache, the cache holds the same.
    require_table_equal(&h.loaded(info.id).unwrap(), &load_tbl);
}

/// Go `TestDumpVer2Stats`.
#[test]
fn test_dump_ver2_stats() {
    dumped_statistics_load_unchanged(
        "create table t(a int, b varchar(10))",
        "insert into t value(1, 'aaa'), (3, 'aab'), (5, 'bba'), (2, 'bbb'), (4, 'cca'), (6, 'ccc')",
    );
}

/// Go `TestLoadStatsForNewCollation`.
#[test]
fn test_load_stats_for_new_collation() {
    dumped_statistics_load_unchanged(
        "create table t(a int, b varchar(3) collate utf8mb4_unicode_ci)",
        "insert into t value(1, 'aaa'), (1, 'aaa'), (3, 'aab'), (3, 'aab'), (5, 'bba'), (2, 'bbb'), (4, 'cca'), (6, 'ccc'), (7, 'Ste')",
    );
}

/// Go `TestLoadStatsFromOldVersion`: old dumps may still contain the removed
/// `ext_stats` field.
#[test]
fn test_load_stats_from_old_version() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t(a int, b int, index idx(b))");
    let is = tk.info_schema();
    let h = Handle::of_domain(&mut tk);
    h.update(&is).unwrap();
    let item = |size: i64| {
        serde_json::json!({
            "histogram": {"ndv": 0}, "cm_sketch": null, "null_count": 0, "tot_col_size": size,
            "last_update_version": 440_735_055_846_047_747_u64, "correlation": 0,
        })
    };
    let json: JsonTable = serde_json::from_value(serde_json::json!({
        "database_name": "test",
        "table_name": "t",
        "columns": {"a": item(256), "b": item(256)},
        "indices": {"idx": item(0)},
        "ext_stats": [{"stats_name": "s1", "string_vals": "", "cols": [1, 2], "scalar_vals": 1, "type": 1}],
        "count": 256,
        "modify_count": 256,
        "partitions": null,
    }))
    .unwrap();
    load_stats(&h, &is, &json).unwrap();
    let stats = h.loaded(table_info(&is, "t").id).unwrap();
    stats.hist_coll.for_each_column(|_, column| {
        assert!(!column.is_stats_initialized());
        false
    });
    stats.hist_coll.for_each_index(|_, index| {
        assert!(!index.stats_loaded_status.stats_initialized());
        false
    });
}

/// Go `TestPersistStats`.
#[test]
fn test_persist_stats() {
    let mut tk = TestKit::new();
    tk.must_exec(&format!("CREATE TABLE t1 (a int, b int, primary key(a), index idx(b)) {FOUR_RANGES}"));
    tk.must_exec("CREATE TABLE t2 (a int, b int, primary key(a), index idx(b))");
    for i in 1..21 {
        tk.must_exec(&format!("insert into t1 values ({i}, {i})"));
        tk.must_exec(&format!("insert into t2 values ({i}, {i})"));
    }
    tk.must_exec("analyze table t1");
    tk.must_exec("analyze table t2");
    let is = tk.info_schema();
    Handle::of_domain(&mut tk).update(&is).unwrap();
    for (table, count) in [("t1", 5), ("t2", 1)] {
        let mut persisted = 0;
        let domain = tk.session().domain_handle().unwrap();
        domain
            .persist_stats_by_snapshot("test", &table_info(&is, table), u64::MAX, &mut |json, physical_id| {
                assert!(physical_id > 0);
                assert!(json.unwrap().predicate_columns.is_some());
                persisted += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(persisted, count, "{table}");
    }
}

/// Go `LoadStatsFromJSONNoUpdate` answers `is.TableByName`'s error for a
/// table the schema does not have.
#[test]
fn load_stats_of_a_missing_table_is_error_1146() {
    let mut tk = TestKit::new();
    let json = r#"{"database_name":"test","table_name":"gone","columns":{},"indices":{},"count":0,"modify_count":0,"partitions":null}"#;
    tk.session().set_client_local_file_reader(Arc::new(move |_: &str| Ok(json.as_bytes().to_vec())));
    let error = tk.must_get_err_code("load stats 'gone.json'", 1146);
    assert_eq!(error.message, "Table 'test.gone' doesn't exist");
}

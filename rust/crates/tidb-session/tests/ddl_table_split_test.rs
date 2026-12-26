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


//! Go `pkg/ddl/table_split_test.go`.

use crate::support::testkit::*;

fn table_id(tk: &mut TestKit, schema: &str, table: &str) -> String {
    tk.must_query(&format!(
        "select tidb_table_id from information_schema.tables where table_schema = '{schema}' and table_name = '{table}'"
    ))
    .rows()[0][0]
    .clone()
}

fn partition_ids(tk: &mut TestKit, table: &str) -> Vec<String> {
    tk.must_query(&format!(
        "select tidb_partition_id from information_schema.partitions where table_schema = 'test' and table_name = '{table}' order by partition_ordinal_position"
    ))
    .rows()
    .iter()
    .map(|row| row[0].clone())
    .collect()
}

/// Go `checkRegionStartWithTableID`: the Region holding the table's first
/// key starts exactly at its prefix.
fn check_region_start_with_table_id(tk: &mut TestKit, show: &str, id: &str) {
    let result = tk.must_query(show);
    let rows = result.rows();
    assert!(
        rows.iter().any(|row| row[1] == format!("t_{id}_")),
        "{show}: no region starts at t_{id}_: {rows:?}"
    );
}

/// Go `TestTableSplit`, without its split-policy tables (`SPLIT BETWEEN ...
/// REGIONS` as a table option is not ported). `ddl.EnableSplitTableRegion`
/// gives a new table (each partition) a Region of its own; off, only
/// `PRE_SPLIT_REGIONS` splits, and an ordinary table shares the Region that
/// holds its keys.
#[test]
fn test_table_split() {
    use std::sync::atomic::Ordering;
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, Ordering::Relaxed);
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    // Synced split table region.
    tk.must_exec("set @@session.tidb_scatter_region = 'table'");
    tk.must_exec("create table t_part (a int key) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))");
    tk.must_query("select @@global.tidb_scatter_region;").check([""]);
    tk.must_exec("set @@global.tidb_scatter_region = 'table'");
    let mut tk = tk.new_tk();
    tk.must_exec("use test");
    tk.must_exec("create table t_part_2 (a int key) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))");
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(0, Ordering::Relaxed);

    tk.must_exec("create table t_implicit_split_disabled (a bigint)");
    let result = tk.must_query("show table t_implicit_split_disabled regions");
    assert_eq!(result.rows().len(), 1);
    // The Region is shared: it does not start at the table's prefix.
    let id = table_id(&mut tk, "test", "t_implicit_split_disabled");
    assert_ne!(result.rows()[0][1], format!("t_{id}_"), "{:?}", result.rows());

    // Explicit split options take effect even when automatic table splitting
    // is disabled.
    tk.must_exec("create table t_pre_split_with_split_table_disabled (a bigint) shard_row_id_bits = 2 pre_split_regions = 2");
    assert_eq!(tk.must_query("show table t_pre_split_with_split_table_disabled regions").rows().len(), 4);

    let id = table_id(&mut tk, "mysql", "tidb");
    check_region_start_with_table_id(&mut tk, "show table mysql.tidb regions", &id);
    for (table, partitions) in [("t_part", ["p0", "p1"]), ("t_part_2", ["p0", "p1"])] {
        for (partition, id) in partitions.iter().zip(partition_ids(&mut tk, table)) {
            check_region_start_with_table_id(&mut tk, &format!("show table {table} partition ({partition}) regions"), &id);
        }
    }
}

/// Go `onTruncateTable`, `onAddTablePartition` and `onTruncateTablePartition` pre-split the new table /
/// partitions (`preSplitAndScatterTable`, `preSplitAndScatter`): explicit
/// split options give the truncated table and an added partition their
/// regions again, captured from Go master as 4 each.
#[test]
fn truncate_and_add_partition_pre_split_like_go() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t_trunc (a bigint) shard_row_id_bits = 2 pre_split_regions = 2");
    tk.must_exec("truncate table t_trunc");
    let id = table_id(&mut tk, "test", "t_trunc");
    let result = tk.must_query("show table t_trunc regions");
    assert_eq!(result.rows().len(), 4, "{:?}", result.rows());
    check_region_start_with_table_id(&mut tk, "show table t_trunc regions", &id);

    // `split-table`: the truncated table's new id gets its own region.
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, std::sync::atomic::Ordering::Relaxed);
    tk.must_exec("create table t_trunc_split (a int)");
    tk.must_exec("truncate table t_trunc_split");
    tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(0, std::sync::atomic::Ordering::Relaxed);
    let id = table_id(&mut tk, "test", "t_trunc_split");
    check_region_start_with_table_id(&mut tk, "show table t_trunc_split regions", &id);

    tk.must_exec("create table t_add (a bigint) shard_row_id_bits = 2 pre_split_regions = 2 partition by range(a) (partition p0 values less than (10))");
    tk.must_exec("alter table t_add add partition (partition p1 values less than (20))");
    let result = tk.must_query("show table t_add partition (p1) regions");
    assert_eq!(result.rows().len(), 4, "{:?}", result.rows());
    // Go `onTruncateTablePartition`: so does a truncated partition.
    tk.must_exec("alter table t_add truncate partition p0");
    let result = tk.must_query("show table t_add partition (p0) regions");
    assert_eq!(result.rows().len(), 4, "{:?}", result.rows());
}

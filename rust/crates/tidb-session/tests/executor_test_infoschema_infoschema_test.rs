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

//! Go `pkg/executor/test/infoschema/infoschema_test.go` (`TestShowColumnsWithSubQueryView`, `TestTableRowsOnlySkipsColumnLengthRead`), on the mock store through the session, as Go's testkit
//! runs it.

use crate::support::testkit::*;

/// Go `TestShowColumnsWithSubQueryView` (issue 36426): reading a view's
/// columns never builds its data source nor sends a coprocessor request.
#[test]
fn test_show_columns_with_sub_query_view() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");

    tk.must_exec("set @@global.tidb_schema_cache_size = 0;");

    tk.must_exec("CREATE TABLE added (`id` int(11), `name` text, `some_date` timestamp);");
    tk.must_exec("CREATE TABLE incremental (`id` int(11), `name`text, `some_date` timestamp);");
    tk.must_exec("create view temp_view as (select * from `added` where id > (select max(id) from `incremental`));");
    // Show columns should not send coprocessor request to the storage.
    let _send = tidb_failpoint::enable_for_test("tikvStoreSendReqResult", "return(timeout)");
    let _build = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/planner/core/BuildDataSourceFailed",
        "panic",
    );

    // `int`, not Go testkit's `int(11)`: integer types print as tidb-server
    // prints them (`main.go` applies `deprecate-integer-display-length`,
    // which Go's testkit never runs).
    tk.must_query("show columns from temp_view;").check([
        "id int YES  <nil> ",
        "name text YES  <nil> ",
        "some_date timestamp YES  <nil> ",
    ]);
    tk.must_query(
        "select COLUMN_NAME from information_schema.columns where table_name = 'temp_view';",
    )
    .check(["id", "name", "some_date"]);
    tk.must_exec("set @@global.tidb_schema_cache_size = default;");
}

/// Go `TestTableRowsOnlySkipsColumnLengthRead` (issue 69818): a query of
/// only `TABLE_ROWS` never reads `mysql.stats_histograms`. Go's DDL-event
/// handling (`HandleNextDDLEventWithTxn`) has nothing to do here: analyze
/// writes the stats tables these queries read.
#[test]
fn test_table_rows_only_skips_column_length_read() {
    let mut tk = TestKit::new();

    // Count reads of mysql.stats_histograms.
    let col_length_reads = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let counter = std::sync::Arc::clone(&col_length_reads);
    let _reads = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/statistics/handle/storage/getColLengthTables",
        move |_| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        },
    );
    let reads = || col_length_reads.load(std::sync::atomic::Ordering::SeqCst);

    tk.must_exec("use test");
    tk.must_exec("create table t_rows (a int, b int, c varchar(5), primary key(a), index idx(c))");
    tk.must_exec(
        "create table t_rows_part (a int, b varchar(5), unique key ub(b) global, key ia(a)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
    );
    tk.must_exec(r#"insert into t_rows values (1, 2, "c"), (2, 3, "d"), (3, 4, "e")"#);
    tk.must_exec(r#"insert into t_rows_part values (1, "a"), (12, "bb")"#);
    // Analyze so that the varchar columns get a non-zero tot_col_size in
    // mysql.stats_histograms and the size columns below really depend on it.
    tk.must_exec("analyze table t_rows all columns");
    tk.must_exec("analyze table t_rows_part all columns");

    // Only TABLE_ROWS is requested: mysql.stats_histograms must not be read.
    let base = reads();
    tk.must_query("select table_rows from information_schema.tables where table_name='t_rows'")
        .check(["3"]);
    tk.must_query(
        "select table_rows from information_schema.tables where table_name='t_rows_part'",
    )
    .check(["2"]);
    tk.must_query("select partition_name, table_rows from information_schema.partitions where table_name='t_rows_part'")
        .check(["p0 1", "p1 1"]);
    assert_eq!(base, reads());

    // Size related columns are requested: mysql.stats_histograms is read and
    // the results are correct even though the previous queries only refreshed
    // the row counts.
    tk.must_query("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t_rows'")
        .check(["3 18 54 6"]);
    // INDEX_LENGTH of the partitioned table includes the global index length,
    // which is calculated on the table level. See issue #54173.
    tk.must_query("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t_rows_part'")
        .check(["2 10 21 21"]);
    let after_tables = reads();
    assert!(after_tables > base);
    tk.must_query("select partition_name, table_rows, data_length, index_length from information_schema.partitions where table_name='t_rows_part'")
        .check(["p0 1 10 8", "p1 1 11 8"]);
    assert!(reads() > after_tables);
}

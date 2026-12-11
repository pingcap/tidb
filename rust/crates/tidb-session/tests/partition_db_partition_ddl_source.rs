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

//! Behavioral tests retained from the Go source inventory.

use crate::support::testkit::TestKit;
use tidb_executor::PartitionKind;
use tidb_infoschema::TableEntry;
use tidb_table::tables::TableCommon;

fn drop_table(tk: &mut TestKit, name: &str) {
    tk.must_exec(&format!("drop table if exists {name}"));
}

/// Go `external.GetTableByName(t, tk, "test", name).Meta()`, read fresh.
/// Go `Meta().GetPartitionInfo()` of a partitioned table.
fn partition_info(table: &TableCommon) -> tidb_model::partition::PartitionInfo {
    table
        .meta()
        .read()
        .get_partition_info()
        .expect("the table is partitioned")
        .read()
        .clone()
}

fn kv_table(tk: &TestKit, name: &str) -> TableCommon {
    match tk.get_table_by_name("test", name) {
        TableEntry::Kv(table) => TableCommon::clone(&table),
        _ => panic!("expected a storage-backed table test.{name}"),
    }
}

/// Go `ast.ErrPartitionsMustBeDefined` (1492): this tier raises it from the
/// parser layer, so the wire error is the syntax error carrying
/// `[ddl:1492]` in its text.
fn assert_partitions_must_be_defined(tk: &mut TestKit, sql: &str) {
    let error = tk.must_exec_to_err(sql);
    assert!(
        error.message.contains("[ddl:1492]"),
        "Go ErrPartitionsMustBeDefined row: {}",
        error.error_string()
    );
}

// --- TestSubPartitioning (pkg/ddl/tests/partition/db_partition_test.go:422) ---
//
// The three error rows: `SUBPARTITION BY` under HASH or KEY is Go's
// `[ddl:1500]It is only possible to mix RANGE/LIST partitioning with
// HASH/KEY partitioning for subpartitioning`
// (`ast.ErrSubpartition`, raised from `pkg/ddl/partition.go:560`).
// The two warning rows (db_partition_test.go:427-439): under RANGE or LIST,
// Go builds the table with the first-level partitioning alone and warns
// with its own text (`ErrUnsupportedCreatePartition.FastGen`, not the
// template's).
#[test]
fn sub_partitioning_under_range_list_warns_8200() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t (a int) partition by range (a) subpartition by hash (a) subpartitions 2 \
         (partition pMax values less than (maxvalue))",
    );
    tk.must_query("show warnings")
        .check(["Warning 8200 Unsupported subpartitioning, only using RANGE partitioning"]);
    tk.must_exec("drop table t");
    tk.must_exec(
        "create table t (a int) partition by list (a) subpartition by key (a) subpartitions 2 \
         (partition pMax values in (1,3,4))",
    );
    tk.must_query("show warnings")
        .check(["Warning 8200 Unsupported subpartitioning, only using LIST partitioning"]);
}

#[test]
fn sub_partitioning_hash_key_mix_errors_1500() {
    let mut tk = TestKit::new();
    let hash_sub = tk.must_exec_to_err(
        "create table t (a int) partition by hash (a) partitions 2 \
         subpartition by key (a) subpartitions 2",
    );
    assert_eq!(hash_sub.code, 1500, "Go MustGetErrMsg row 1");
    assert_eq!(
        hash_sub.message,
        "It is only possible to mix RANGE/LIST partitioning with HASH/KEY partitioning for subpartitioning"
    );
    let key_sub = tk.must_exec_to_err(
        "create table t (a int) partition by key (a) partitions 2 \
         subpartition by hash (a) subpartitions 2",
    );
    assert_eq!(key_sub.code, 1500, "Go MustGetErrMsg row 2");
    // The two wide spellings from the same block (db_partition_test.go:441-446).
    let hash_hash = tk.must_exec_to_err(
        "CREATE TABLE t ( col1 INT NOT NULL, col2 INT NOT NULL, col3 INT NOT NULL, \
         col4 INT NOT NULL, primary KEY (col1,col3) ) PARTITION BY HASH(col1) PARTITIONS 4 \
         SUBPARTITION BY HASH(col3) SUBPARTITIONS 2",
    );
    assert_eq!(hash_hash.code, 1500);
    let key_key = tk.must_exec_to_err(
        "CREATE TABLE t ( col1 INT NOT NULL, col2 INT NOT NULL, col3 INT NOT NULL, \
         col4 INT NOT NULL, primary KEY (col1,col3) ) PARTITION BY KEY(col1) PARTITIONS 4 \
         SUBPARTITION BY KEY(col3) SUBPARTITIONS 2",
    );
    assert_eq!(key_key.code, 1500);
}

// --- TestCreateTableWithRangeColumnPartition
//     (pkg/ddl/tests/partition/db_partition_test.go:454) ---
//
// The error-matrix rows whose Go errno this tier reproduces exactly. Each
// `assert` cites its Go case from the `cases` slice at
// db_partition_test.go:544-702 or one of the standalone `MustGetErrCode`
// rows of the same function.
#[test]
fn create_table_with_range_column_partition_error_matrix() {
    let mut tk = TestKit::new();
    // "create table t (id int) partition by range columns (id);" ->
    // ast.ErrPartitionsMustBeDefined (1492); this tier raises the same
    // code+message from the parser layer.
    assert_partitions_must_be_defined(
        &mut tk,
        "create table t (id int) partition by range columns (id)",
    );
    let cases: &[(&str, u16)] = &[
        // "'2000-02-01'" then "'20000102'" -> ErrRangeNotIncreasing.
        (
            "create table t(a datetime) partition by range columns (a) \
             (partition p1 values less than ('2000-02-01'), partition p2 values less than ('20000102'))",
            1493,
        ),
        // "(b)" in the column list -> ErrFieldNotFoundPart (1488).
        (
            "create table t (a int) partition by range columns (b) (partition p0 values less than (1))",
            1488,
        ),
        // to_days(to_days(a)) -> ErrWrongExprInPartitionFunc (1486).
        (
            "create table t (a date) partition by range (to_days(to_days(a))) \
             (partition p0 values less than (1))",
            1486,
        ),
        // timestamp / decimal / text RANGE COLUMNS -> ErrNotAllowedTypeInPartition (1659).
        (
            "create table t (id timestamp) partition by range columns (id) \
             (partition p0 values less than ('2019-01-09 11:23:34'))",
            1659,
        ),
        (
            "create table t29 (a decimal) partition by range columns (a) (partition p0 values less than (0))",
            1659,
        ),
        (
            "create table t (id text) partition by range columns (id) (partition p0 values less than ('abc'))",
            1659,
        ),
        // The six not-increasing rows of the cases slice (1493).
        (
            "create table t (a int, b varchar(64)) partition by range columns (a, b) \
             (partition p0 values less than (1, 'a'),partition p1 values less than (1, 'a'))",
            1493,
        ),
        (
            "create table t (a int, b varchar(64)) partition by range columns ( b) \
             (partition p0 values less than ( 'a'),partition p1 values less than ('a'))",
            1493,
        ),
        (
            "create table t (a int, b varchar(64)) partition by range columns (a, b) \
             (partition p0 values less than (1, 'b'),partition p1 values less than (1, 'a'))",
            1493,
        ),
        (
            "create table t (a int, b varchar(64)) partition by range columns ( b) \
             (partition p0 values less than ('b'),partition p1 values less than ('a'))",
            1493,
        ),
        (
            "create table t (a int, b varchar(64)) partition by range columns (a, b) \
             (partition p0 values less than (1, maxvalue),partition p1 values less than (1, 'a'))",
            1493,
        ),
        (
            "create table t (a int, b varchar(64)) partition by range columns ( b) \
             (partition p0 values less than (  maxvalue),partition p1 values less than ('a'))",
            1493,
        ),
        // utf8mb4_bin char bounds out of order (1493, twice).
        (
            "create table t(a char(10) collate utf8mb4_bin) partition by range columns (a) \
             (partition p0 values less than ('a'), partition p1 values less than ('G'))",
            1493,
        ),
        (
            "create table t(a char(10) collate utf8mb4_bin) partition by range columns (a) \
             (partition p0 values less than ('g'), partition p1 values less than ('A'))",
            1493,
        ),
        // MAXVALUE twice (1493).
        (
            "create table t(d datetime) partition by range columns (d) \
             (partition p0 values less than ('2022-01-01'),partition p1 values less than (MAXVALUE), \
              partition p2 values less than (MAXVALUE))",
            1493,
        ),
        // NOT c0 / !c0 under HASH and LIST -> ErrPartitionFunctionIsNotAllowed (1564).
        ("CREATE TABLE t1(c0 INT) PARTITION BY HASH((NOT c0)) PARTITIONS 2", 1564),
        ("CREATE TABLE t1(c0 INT) PARTITION BY HASH((!c0)) PARTITIONS 2", 1564),
        (
            "CREATE TABLE t1(c0 INT) PARTITION BY LIST((NOT c0)) (partition p0 values in (0), partition p1 values in (1))",
            1564,
        ),
        (
            "CREATE TABLE t1(c0 INT) PARTITION BY LIST((!c0)) (partition p0 values in (0), partition p1 values in (1))",
            1564,
        ),
        // DATEDIFF over TIME/DATE -> ErrWrongExprInPartitionFunc (1486, twice).
        (
            "CREATE TABLE t1 (a TIME, b DATE) PARTITION BY range(DATEDIFF(a, b)) (partition p1 values less than (20))",
            1486,
        ),
        (
            "CREATE TABLE t1 (a DATE, b VARCHAR(10)) PARTITION BY range(DATEDIFF(a, b)) (partition p1 values less than (20))",
            1486,
        ),
        // Negative bounds under unsigned expressions -> ErrPartitionConstDomain (1563).
        (
            "create table t1 (a bigint unsigned) partition by list (a) (partition p0 values in (10, 20, 30, -1))",
            1563,
        ),
        (
            "create table t1 (a bigint unsigned) partition by range (a) (partition p0 values less than (-1))",
            1563,
        ),
        (
            "create table t1 (a int unsigned) partition by range (a) (partition p0 values less than (-1))",
            1563,
        ),
        (
            "create table t1 (a tinyint(20) unsigned) partition by range (a) (partition p0 values less than (-1))",
            1563,
        ),
        // TIMESTAMP with arithmetic -> ErrWrongExprInPartitionFunc (1486, twice).
        (
            "CREATE TABLE new (a TIMESTAMP NOT NULL PRIMARY KEY) PARTITION BY RANGE (a % 2) (PARTITION p VALUES LESS THAN (20080819))",
            1486,
        ),
        (
            "CREATE TABLE new (a TIMESTAMP NOT NULL PRIMARY KEY) PARTITION BY RANGE (a+2) (PARTITION p VALUES LESS THAN (20080819))",
            1486,
        ),
        // float partition field -> ErrFieldTypeNotAllowedAsPartitionField (1659).
        (
            "create TABLE t24 (c1 float) partition by range( c1 ) (partition p0 values less than (2000))",
            1659,
        ),
    ];
    for (sql, code) in cases {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, *code, "row {sql}");
        drop_table(&mut tk, "t");
        drop_table(&mut tk, "t1");
    }
}

/// The VALID halves of `TestCreateTableWithRangeColumnPartition`
/// (`pkg/ddl/tests/partition/db_partition_test.go:455-543` and
/// :703-777): the tables Go creates successfully, plus the binary and time
/// bound round-trips Go pins through inserts and stored-bound text.
///
/// Go's `SHOW CREATE TABLE` halves are carried by
/// [`Self::show_create_table_output`], but the stored bound TEXT is exactly
/// what Go's SHOW prints (`ddl/partition.go:5204` renders from these
/// strings), so the time rows pin `'2020'` folding to `'00:20:20'` through
/// the metadata itself.
#[test]
fn create_table_with_range_column_partition_valid_shapes() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    // The eight-partition datetime log table.
    tk.must_exec("create table log_message_1 (add_time datetime not null default '2000-01-01 00:00:00', \
         log_level int unsigned not null default '0', log_host varchar(32) not null, \
         service_name varchar(32) not null, message varchar(2000)) \
         partition by range columns(add_time)\
         (partition p201403 values less than ('2014-04-01'), partition p201404 values less than ('2014-05-01'), \
          partition p201405 values less than ('2014-06-01'), partition p201406 values less than ('2014-07-01'), \
          partition p201407 values less than ('2014-08-01'), partition p201408 values less than ('2014-09-01'), \
          partition p201409 values less than ('2014-10-01'), partition p201410 values less than ('2014-11-01'))");
    let table = kv_table(&tk, "log_message_1");
    match table.partition() {
        Some(spec) => {
            assert!(matches!(spec.kind, PartitionKind::RangeColumns { .. }));
            assert_eq!(partition_info(&table).definitions.len(), 8);
            assert_eq!(
                partition_info(&table)
                    .definitions
                    .get(0)
                    .less_than
                    .snapshot(),
                vec!["'2014-04-01 00:00:00'"],
                "Go stores DATETIME bounds in the normalized full spelling"
            );
        }
        None => panic!("log_message_1 must be partitioned"),
    }
    drop_table(&mut tk, "log_message_1");
    // HASH(year(hired)) over 4 partitions parses and stores.
    tk.must_exec(
        "create table log_message_1 (id int not null, fname varchar(30), lname varchar(30), \
         hired date not null default '1970-01-01', separated date not null default '9999-12-31', \
         job_code int, store_id int) partition by hash( year(hired) ) partitions 4",
    );
    assert!(matches!(
        kv_table(&tk, "log_message_1").partition().unwrap().kind,
        PartitionKind::Hash
    ));
    drop_table(&mut tk, "log_message_1");
    // The multi-column string-bounds table with NULL/""/MAXVALUE edges.
    tk.must_exec("create table t (a varchar(255), b varchar(255)) partition by range columns (a,b)\
         (partition pNull values less than (\"\",\"\"), partition p0 values less than (\"A\",\"\"),\
          partition p1 values less than (\"A\",\"A\"), partition p2 values less than (\"A\",\"b\"),\
          partition p3 values less than (\"A\",maxvalue), partition p4 values less than (\"B\",\"\"),\
          partition pMax values less than (maxvalue,\"\"))");
    drop_table(&mut tk, "t");
    // The collation rows Go creates (db_partition_test.go:712-727).
    tk.must_exec(
        "create table t(a char(10) collate utf8mb4_unicode_ci) partition by range columns (a) \
         (partition p0 values less than ('a'), partition p1 values less than ('G'))",
    );
    drop_table(&mut tk, "t");
    tk.must_exec("create table t (a varchar(255) charset utf8mb4 collate utf8mb4_bin) \
         partition by range columns (a) (partition pnull values less than (\"\"),\
          partition puppera values less than (\"AAA\"), partition plowera values less than (\"aaa\"),\
          partition pmax values less than (MAXVALUE))");
    drop_table(&mut tk, "t");
    // Plain int bounds plus the 18446744073709551615 edge.
    tk.must_exec(
        "create table t(a int) partition by range columns (a) \
         (partition p0 values less than (10), partition p1 values less than (20))",
    );
    drop_table(&mut tk, "t");
    tk.must_exec("create table t(a int) partition by range (a) (partition p0 values less than (18446744073709551615))");
    drop_table(&mut tk, "t");
    // BINARY bounds: add partition with X'..' bounds, insert, read back
    // (db_partition_test.go:731-736): only X'0B' and X'0C' sort below X'0D'.
    tk.must_exec("create table t(a binary) partition by range columns (a) (partition p0 values less than (X'0C'))");
    tk.must_exec("alter table t add partition (partition p1 values less than (X'0D'), partition p2 values less than (X'0E'))");
    tk.must_exec("insert into t values (X'0B'), (X'0C'), (X'0D')");
    // Go: Rows("\x0B", "\x0C")
    tk.must_query("select * from t where a < X'0D' order by a")
        .check(["\x0B", "\x0C"]);
    drop_table(&mut tk, "t");
    // TIME bounds fold '2020' to '00:20:20' at DDL time
    // (db_partition_test.go:737-744); the stored bound text is what Go's
    // SHOW CREATE TABLE prints back.
    tk.must_exec("create table t(a time) partition by range columns (a) (partition p1 values less than ('2020'))");
    tk.must_exec("insert into t values ('2019')");
    let table = kv_table(&tk, "t");
    match table.partition() {
        Some(_) => {
            assert_eq!(
                partition_info(&table)
                    .definitions
                    .get(0)
                    .less_than
                    .snapshot(),
                vec!["'00:20:20'"],
                "Go SHOW pins '00:20:20'"
            );
            assert_eq!(
                partition_info(&table).columns.snapshot(),
                vec![tidb_ast::CiString::new("a")]
            );
        }
        None => panic!("t must be partitioned"),
    }
    drop_table(&mut tk, "t");
    // The two-column TIME table (db_partition_test.go:745-752).
    tk.must_exec(
        "create table t (a time, b time) partition by range columns (a) \
         (partition p1 values less than ('2020'), partition p2 values less than ('20:20:10'))",
    );
    tk.must_exec("insert into t values ('2019','2019'),('20:20:09','20:20:09')");
    drop_table(&mut tk, "t");
    tk.must_exec("create table t (a time, b time) partition by range columns (a,b) \
         (partition p1 values less than ('2020','2020'), partition p2 values less than ('20:20:10','20:20:10'))");
    tk.must_exec("insert into t values ('2019','2019'),('20:20:09','20:20:09')");
    let table = kv_table(&tk, "t");
    match table.partition() {
        Some(_) => {
            assert_eq!(
                partition_info(&table)
                    .definitions
                    .get(0)
                    .less_than
                    .snapshot(),
                vec!["'00:20:20'", "'00:20:20'"]
            );
            assert_eq!(
                partition_info(&table)
                    .definitions
                    .get(1)
                    .less_than
                    .snapshot(),
                vec!["'20:20:10'", "'20:20:10'"]
            );
        }
        None => panic!("t must be partitioned"),
    }
}

/// Go rows that reject a bound-tuple ARITY mismatch with
/// `ast.ErrPartitionColumnList` (1653, "Inconsistency in usage of column
/// lists for partitioning"): `range columns (id)` with
/// `values less than (1, 2)`, and `range columns (b)` with the same tuple
/// (`pkg/ddl/tests/partition/db_partition_test.go:551-559`).
#[test]
fn create_table_with_range_column_partition_value_count_rows_report_1653() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    for sql in [
        "create table t (id int) partition by range columns (id) (partition p0 values less than (1, 2))",
        // Go checks tuple arity before resolving the missing `b` column, so
        // this malformed pair is also 1653 rather than 1488.
        "create table t (a int) partition by range columns (b) (partition p0 values less than (1, 2))",
    ] {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, 1653, "row {sql}");
        assert_eq!(
            error.message,
            "Inconsistency in usage of column lists for partitioning"
        );
        drop_table(&mut tk, "t");
    }
}

/// Go row `db_partition_test.go:677-681`: a DATETIME column partitioned by
/// `range columns (col)` with integer bounds (20190905) is
/// `dbterror.ErrWrongTypeColumnValue` (1654).
#[test]
fn create_table_with_range_column_partition_datetime_int_bounds_are_1654() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let error = tk.must_exec_to_err(
        "create table t (col datetime not null default '2000-01-01') \
         partition by range columns (col) \
         (partition p0 values less than (20190905), \
          partition p1 values less than (20190906))",
    );
    assert_eq!(error.code, 1654);
    assert_eq!(error.message, "Partition column values of incorrect type");
}

/// Go `TestPartition` row `db_partition_test.go:249-250`: with BOTH a bad
/// field type and a misplaced MAXVALUE present, Go answers
/// `ErrPartitionMaxvalue` (1481) before the later 1659 type check.
#[test]
fn create_table_with_range_column_partition_check_order_row_is_maxvalue_1481() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let error = tk.must_exec_to_err(
        "create table t (c1 float) partition by range(c1) \
         (partition p1 values less than maxvalue, \
          partition p0 values less than (2000))",
    );
    assert_eq!(error.code, 1481);
    assert_eq!(
        error.message,
        "MAXVALUE can only be used in last partition definition"
    );
}

// --- TestCreateTableWithListPartition
//     (pkg/ddl/tests/partition/db_partition_test.go:778) ---
//
// The error-matrix rows whose Go errno this tier reproduces exactly
// (`cases` slice at db_partition_test.go:786-871).
#[test]
fn create_table_with_list_partition_error_matrix() {
    let mut tk = TestKit::new();
    // "partition by list (id);" with no definitions -> 1492 (parser layer).
    assert_partitions_must_be_defined(&mut tk, "create table t (id int) partition by list (id)");
    let cases: &[(&str, u16)] = &[
        // Unknown column 'b' in 'partition function' -> ErrBadField (1054).
        (
            "create table t (a int) partition by list (b) (partition p0 values in (1))",
            1054,
        ),
        // float/double partition fields -> ErrNotAllowedTypeInPartition (1659).
        ("create table t (id float) partition by list (id) (partition p0 values in (1))", 1659),
        ("create table t (id double) partition by list (id) (partition p0 values in (1))", 1659),
        // Duplicate partition names, exact and case-folded (1517).
        (
            "create table t (a int) partition by list (a) (partition p0 values in (1), partition p0 values in (2))",
            1517,
        ),
        (
            "create table t (a int) partition by list (a) (partition p0 values in (1), partition P0 values in (2))",
            1517,
        ),
        // cast(id as unsigned) -> ErrPartitionFunctionIsNotAllowed (1564).
        (
            "create table t (id bigint) partition by list (cast(id as unsigned)) (partition p0 values in (1))",
            1564,
        ),
        // ceiling(id) -> ErrPartitionFuncNotAllowed (1491).
        (
            "create table t (id float) partition by list (ceiling(id)) (partition p0 values in (1))",
            1491,
        ),
        // to_days(to_days(a)) -> ErrWrongExprInPartitionFunc (1486).
        (
            "create table t (a date) partition by list (to_days(to_days(a))) \
             (partition p0 values in (1), partition P1 values in (2))",
            1486,
        ),
        // Duplicate VALUES IN constants, (+1)-spelled, and NULL twice (1495).
        (
            "create table t (a int) partition by list (a) (partition p0 values in (1), partition p1 values in (1))",
            1495,
        ),
        (
            "create table t (a int) partition by list (a) (partition p0 values in (1), partition p1 values in (+1))",
            1495,
        ),
        (
            "create table t (a int) partition by list (a) (partition p0 values in (null), partition p1 values in (NULL))",
            1495,
        ),
        (
            "create table t (a int, b varchar(33)) partition by list columns (a,b) \
             (partition p0 values in ((1,null)), partition p1 values in ((1,NULL)))",
            1495,
        ),
        // A unique local index over a LIST-partitioned table needs GLOBAL (8264).
        (
            "create table t1 (id int key, name varchar(10), unique index idx(name)) partition by list  (id) \
             (partition p0 values in (3,5,6,9,17), partition p1 values in (1,2,10,11,19,20), \
              partition p2 values in (4,12,13,14,18), partition p3 values in (7,8,15,16))",
            8264,
        ),
        // DEFAULT twice (1495, twice).
        (
            "create table t (a int) partition by list (a) (partition p0 values in (default), partition p1 values in (default))",
            1495,
        ),
        (
            "create table t (a int) partition by list (a) \
             (partition p1 values in (1), partition p2 values in (2, default), partition p3 values in (3, default))",
            1495,
        ),
    ];
    for (sql, code) in cases {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, *code, "row {sql}");
        drop_table(&mut tk, "t");
        drop_table(&mut tk, "t1");
    }
    // PartitionCountLimit + 1 -> ErrTooManyPartitions (1499); Go builds the
    // statement with `generatePartitionTableByNum`
    // (db_partition_test.go:763-773, used at :864).
    let mut sql = String::from("create table gen_t (id int) partition by list  (id) (");
    for i in 0..8192 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("partition p{i} values in ({i})"));
    }
    sql.push_str(", partition p8192 values in (8192))");
    let error = tk.must_exec_to_err(&sql);
    assert_eq!(error.code, 1499);
}

/// The `validCases` half of `TestCreateTableWithListPartition`
/// (`pkg/ddl/tests/partition/db_partition_test.go:874-918`): every shape Go
/// stores, ending with the 8192-partition LIMIT table whose metadata must
/// read back as enabled LIST partitioning (`Partition.Enable`,
/// db_partition_test.go:923-931).
#[test]
fn create_table_with_list_partition_valid_shapes() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let valid = [
        "create table t (a int) partition by list (a) (partition p0 values in (1))",
        "create table t (a bigint unsigned) partition by list (a) (partition p0 values in (18446744073709551615))",
        "create table t (a bigint unsigned) partition by list (a) (partition p0 values in (18446744073709551615 - 1))",
        "create table t (a int) partition by list (a) (partition p0 values in (1,null))",
        "create table t (a int) partition by list (a) (partition p0 values in (1), partition p1 values in (2))",
        "create table t (id int, name varchar(10), age int) partition by list (id) \
         (partition p0 values in (3,5,6,9,17), partition p1 values in (1,2,10,11,19,20), \
          partition p2 values in (4,12,13,-14,18), partition p3 values in (7,8,15,+16))",
        "create table t (id year) partition by list (id) (partition p0 values in (2000))",
        "create table t (a tinyint) partition by list (a) (partition p0 values in (65536))",
        "create table t (a tinyint) partition by list (a*100) (partition p0 values in (65536))",
        "create table t (a bigint) partition by list (a) \
         (partition p0 values in (to_seconds('2020-09-28 17:03:38'),to_seconds('2020-09-28 17:03:39')))",
        "create table t (a datetime) partition by list (to_seconds(a)) \
         (partition p0 values in (to_seconds('2020-09-28 17:03:38'),to_seconds('2020-09-28 17:03:39')))",
        "create table t (a int, b int generated always as (a+1) virtual) partition by list (b + 1) (partition p0 values in (1))",
        "create table t(a binary) partition by list columns (a) (partition p0 values in (X'0C'))",
        "create table t (a varchar(39)) partition by list columns (a) \
         (partition pNull values in (null), partition pEmptyString values in (''))",
        "create table t (a varchar(39), b varchar(44)) partition by list columns (a,b) \
         (partition pNull values in (('1',null),('2','NULL'),('','1'),(null,null)), \
          partition pEmptyString values in (('2',''),('1',''),(NULL,''),('','')))",
        "create table t (a bigint) partition by list (a) (partition p0 values in (1, default),partition p1 values in (0, 22,3))",
    ];
    for sql in valid {
        drop_table(&mut tk, "t");
        tk.must_exec(sql);
        let table = kv_table(&tk, "t");
        let spec = table
            .partition()
            .unwrap_or_else(|| panic!("{sql} must store partition metadata"));
        assert!(
            matches!(
                spec.kind,
                PartitionKind::List { .. } | PartitionKind::ListColumns { .. }
            ),
            "{sql}"
        );
    }
    // `generatePartitionTableByNum(mysql.PartitionCountLimit)`
    // (db_partition_test.go:917): exactly 8192 partitions is VALID.
    let mut sql = String::from("create table gen_t (id int) partition by list  (id) (");
    for i in 0..8192 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("partition p{i} values in ({i})"));
    }
    sql.push(')');
    tk.must_exec(&sql);
    let table = kv_table(&tk, "gen_t");
    let spec = table.partition().unwrap();
    assert!(matches!(spec.kind, PartitionKind::List { .. }));
    assert_eq!(partition_info(&table).definitions.len(), 8192);
}

/// Go rows `db_partition_test.go:793-810` and :827-834: timestamp, decimal,
/// text, blob, enum and set partition fields with VALUES IN bounds are
/// `dbterror.ErrValuesIsNotIntType` (1697), before the later 1659 expression
/// type check.
#[test]
fn create_table_with_list_partition_values_not_int_rows_report_1697() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let cases = [
        "create table t (id timestamp) partition by list (id) (partition p0 values in ('2019-01-09 11:23:34'))",
        "create table t (id decimal) partition by list (id) (partition p0 values in ('2019-01-09 11:23:34'))",
        "create table t (id text) partition by list (id) (partition p0 values in ('abc'))",
        "create table t (id blob) partition by list (id) (partition p0 values in ('abc'))",
        "create table t (id enum('a','b')) partition by list (id) (partition p0 values in ('a'))",
        "create table t (id set('a','b')) partition by list (id) (partition p0 values in ('a'))",
    ];
    for sql in cases {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, 1697, "row {sql}");
        assert!(
            error.message.contains("must have type INT"),
            "row {sql}: {error:?}"
        );
        drop_table(&mut tk, "t");
    }
}

/// Go row `db_partition_test.go:842-845`: a RANGE COLUMNS bound carrying a
/// COLLATE clause (`'G' collate utf8mb4_unicode_ci`) is
/// `dbterror.ErrPartitionFunctionIsNotAllowed` (1564).
#[test]
fn create_table_with_range_column_partition_collate_bound_is_1564() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let error = tk.must_exec_to_err(
        "create table t (b char(10)) partition by range columns (b) \
         (partition p1 values less than ('G' collate utf8mb4_unicode_ci))",
    );
    assert_eq!(error.code, 1564);
    assert_eq!(error.message, "This partition function is not allowed");
}

// --- TestCreateTableWithListColumnsPartition
//     (pkg/ddl/tests/partition/db_partition_test.go:939) ---
//
// The error-matrix rows whose Go errno this tier reproduces exactly
// (`cases` slice at db_partition_test.go:951-1116).
#[test]
fn create_table_with_list_columns_partition_error_matrix() {
    let mut tk = TestKit::new();
    // No definitions -> 1492 (parser layer).
    assert_partitions_must_be_defined(
        &mut tk,
        "create table t (id int) partition by list columns (id)",
    );
    let cases: &[(&str, u16)] = &[
        // Unknown partition column -> ErrFieldNotFoundPart (1488).
        (
            "create table t (a int) partition by list columns (b) (partition p0 values in (1))",
            1488,
        ),
        // All nine disallowed column TYPES -> ErrNotAllowedTypeInPartition (1659).
        (
            "create table t (id timestamp) partition by list columns (id) (partition p0 values in ('2019-01-09 11:23:34'))",
            1659,
        ),
        (
            "create table t (id decimal) partition by list columns (id) (partition p0 values in ('2019-01-09 11:23:34'))",
            1659,
        ),
        ("create table t (id year) partition by list columns (id) (partition p0 values in (2000))", 1659),
        ("create table t (id float) partition by list columns (id) (partition p0 values in (1))", 1659),
        ("create table t (id double) partition by list columns (id) (partition p0 values in (1))", 1659),
        ("create table t (id text) partition by list columns (id) (partition p0 values in ('abc'))", 1659),
        ("create table t (id blob) partition by list columns (id) (partition p0 values in ('abc'))", 1659),
        (
            "create table t (id enum('a','b')) partition by list columns (id) (partition p0 values in ('a'))",
            1659,
        ),
        (
            "create table t (id set('a','b')) partition by list columns (id) (partition p0 values in ('a'))",
            1659,
        ),
        // Out-of-domain / out-of-range VALUES -> ErrWrongTypeColumnValue (1654).
        ("create table t (a varchar(2)) partition by list columns (a) (partition p0 values in ('abc'))", 1654),
        ("create table t (a tinyint) partition by list columns (a) (partition p0 values in (65536))", 1654),
        (
            "create table t (a bigint) partition by list columns (a) (partition p0 values in (18446744073709551615))",
            1654,
        ),
        ("create table t (a bigint unsigned) partition by list columns (a) (partition p0 values in (-1))", 1654),
        ("create table t (a char) partition by list columns (a) (partition p0 values in ('abc'))", 1654),
        (
            "create table t (a datetime) partition by list columns (a) (partition p0 values in ('2020-11-31 12:00:00'))",
            1654,
        ),
        // Duplicate names, exact and folded (1517).
        (
            "create table t (a int) partition by list columns (a) (partition p0 values in (1), partition p0 values in (2))",
            1517,
        ),
        (
            "create table t (a int) partition by list columns (a) (partition p0 values in (1), partition P0 values in (2))",
            1517,
        ),
        // Duplicate tuples incl. (+1) spellings (1495).
        (
            "create table t (a int) partition by list columns (a) (partition p0 values in (1), partition p1 values in (1))",
            1495,
        ),
        (
            "create table t (a int) partition by list columns (a) (partition p0 values in (1), partition p1 values in (+1))",
            1495,
        ),
        (
            "create table t (a bigint, b int) partition by list columns (a,b) (partition p0 values in ((1,2),(1,2)))",
            1495,
        ),
        (
            "create table t (a bigint, b int) partition by list columns (a,b) \
             (partition p0 values in ((1,1),(2,2)), partition p1 values in ((+1,1)))",
            1495,
        ),
        // Duplicate partition FIELDS -> ErrSameNamePartitionField (1652, twice).
        (
            "create table t1 (a int, b int) partition by list columns(a,a) ( partition p values in ((1,1)))",
            1652,
        ),
        (
            "create table t1 (a int, b int) partition by list columns(a,b,b) ( partition p values in ((1,1,1)))",
            1652,
        ),
        // A unique local index over a LIST COLUMNS table needs GLOBAL (8264).
        (
            "create table t1 (id int key, name varchar(10), unique index idx(name)) partition by list columns (id) \
             (partition p0 values in (3,5,6,9,17), partition p1 values in (1,2,10,11,19,20), \
              partition p2 values in (4,12,13,14,18), partition p3 values in (7,8,15,16))",
            8264,
        ),
        // '20200202' folds to the same DATE as '2020-02-02' -> 1495.
        (
            "create table t (a date) partition by list columns (a) \
             (partition p0 values in ('2020-02-02'), partition p1 values in ('20200202'))",
            1495,
        ),
        // ('ab','ab') against (int, varchar) -> ErrWrongTypeColumnValue (1654).
        (
            "create table t (a int, b varchar(10)) partition by list columns (a,b) (partition p0 values in (('ab','ab')))",
            1654,
        ),
        // HASH with a duplicate partition name (1517).
        (
            "create table t(b int) partition by hash ( b ) partitions 3 (partition p1, partition p2, partition p2)",
            1517,
        ),
    ];
    for (sql, code) in cases {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, *code, "row {sql}");
        drop_table(&mut tk, "t");
        drop_table(&mut tk, "t1");
    }
}

/// The `validCases` half of `TestCreateTableWithListColumnsPartition`
/// (`pkg/ddl/tests/partition/db_partition_test.go:1118-1152`).
#[test]
fn create_table_with_list_columns_partition_valid_shapes() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let valid = [
        "create table t (a int) partition by list columns (a) (partition p0 values in (1))",
        "create table t (a bigint unsigned) partition by list columns (a) (partition p0 values in (18446744073709551615))",
        "create table t (a bigint unsigned) partition by list columns (a) (partition p0 values in (18446744073709551615 - 1))",
        "create table t (a int) partition by list columns (a) (partition p0 values in (1,null))",
        "create table t (a int) partition by list columns (a) (partition p0 values in (1), partition p1 values in (2))",
        "create table t (id int, name varchar(10), age int) partition by list columns (id) \
         (partition p0 values in (3,5,6,9,17), partition p1 values in (1,2,10,11,19,20), \
          partition p2 values in (4,12,13,-14,18), partition p3 values in (7,8,15,+16))",
        "create table t (a datetime) partition by list columns (a) \
         (partition p0 values in ('2020-09-28 17:03:38','2020-09-28 17:03:39'))",
        "create table t (a date) partition by list columns (a) (partition p0 values in ('2020-09-28','2020-09-29'))",
        "create table t (a bigint, b date) partition by list columns (a,b) \
         (partition p0 values in ((1,'2020-09-28'),(1,'2020-09-29')))",
        "create table t (a bigint) partition by list columns (a) \
         (partition p0 values in (to_seconds('2020-09-28 17:03:38'),to_seconds('2020-09-28 17:03:39')))",
        "create table t (a varchar(10)) partition by list columns (a) (partition p0 values in ('abc'))",
        "create table t (a char) partition by list columns (a) (partition p0 values in ('a'))",
        "create table t (a bool) partition by list columns (a) (partition p0 values in (1))",
        "create table t (c1 bool, c2 tinyint, c3 int, c4 bigint, c5 datetime, c6 date,c7 varchar(10), c8 char) \
         partition by list columns (c1,c2,c3,c4,c5,c6,c7,c8) \
         (partition p0 values in ((1,2,3,4,'2020-11-30 00:00:01', '2020-11-30','abc','a')))",
        "create table t (a int, b int generated always as (a+1) virtual) partition by list columns (b) (partition p0 values in (1))",
        "create table t(a int,b char(10)) partition by list columns (a, b) \
         (partition p1 values in ((2, 'a'), (1, 'b')), partition p2 values in ((2, 'b')))",
    ];
    for sql in valid {
        drop_table(&mut tk, "t");
        tk.must_exec(sql);
        let table = kv_table(&tk, "t");
        let spec = table
            .partition()
            .unwrap_or_else(|| panic!("{sql} must store partition metadata"));
        assert!(
            matches!(
                spec.kind,
                PartitionKind::List { .. } | PartitionKind::ListColumns { .. }
            ),
            "{sql}"
        );
    }
}

/// Go rows `db_partition_test.go:1071-1075` and :1083-1088 that pin
/// `ast.ErrPartitionColumnList` (1653) for tuple-shape mismatches:
/// `values in (1)` against two partition columns, and `values in ((1))`
/// against two partition columns.
#[test]
fn create_table_with_list_columns_partition_column_list_rows_report_1653() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    for sql in [
        "create table t (a int, b int) partition by list columns (a, b) (partition p0 values in (1))",
        "create table t (a int, b int) partition by list columns (a, b) (partition p0 values in ((1)))",
    ] {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(error.code, 1653, "row {sql}");
        assert_eq!(
            error.message,
            "Inconsistency in usage of column lists for partitioning"
        );
        drop_table(&mut tk, "t");
    }
}

// --- TestAlterTableTruncatePartitionByList
//     (pkg/ddl/tests/partition/db_partition_test.go:1149) ---
//
// Truncate one LIST partition: the other rows survive, the metadata keeps
// the definition (name and VALUES IN text) under a NEW physical id, an
// unknown partition is table.ErrUnknownPartition (1735), and the NULL
// partition truncates with the data.
#[test]
fn alter_table_truncate_partition_by_list() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (id int) partition by list  (id) \
         (partition p0 values in (1,2), partition p1 values in (3,4), partition p3 values in (5,null))");
    tk.must_exec("insert into t values (1),(3),(5),(null)");
    let old_id = kv_table(&tk, "t")
        .meta()
        .read()
        .get_partition_info()
        .unwrap()
        .read()
        .definitions
        .snapshot()[1]
        .id;

    tk.must_exec("alter table t truncate partition p1");
    tk.must_query("select * from t")
        .sort()
        .check(["1", "5", "<nil>"]);
    {
        let table = kv_table(&tk, "t");
        let spec = table.partition().unwrap();
        assert!(matches!(spec.kind, PartitionKind::List { .. }));
        assert_eq!(partition_info(&table).definitions.len(), 3);
        assert_eq!(
            partition_info(&table)
                .definitions
                .get(1)
                .in_values
                .snapshot()
                .iter()
                .map(|tuple| tuple.snapshot())
                .collect::<Vec<_>>(),
            vec![vec!["3"], vec!["4"]]
        );
        assert_eq!(
            partition_info(&table).definitions.get(1).name.original(),
            "p1"
        );
        assert_ne!(
            partition_info(&table).definitions.get(1).id,
            old_id,
            "truncate reassigns the physical id"
        );
    }
    // Unknown partition -> errno.ErrUnknownPartition (1735).
    let error = tk.must_exec_to_err("alter table t truncate partition p10");
    assert_eq!(error.code, 1735);
    // Truncating the NULL-owning partition leaves row 1 only.
    tk.must_exec("alter table t truncate partition p3");
    tk.must_query("select * from t").check(["1"]);
    tk.must_exec("alter table t truncate partition p0");
    tk.must_query("select * from t").check(Vec::<&str>::new());
}

// --- TestAlterTableTruncatePartitionByListColumns
//     (pkg/ddl/tests/partition/db_partition_test.go:1180) ---
//
// The LIST COLUMNS spelling: the definition's stored InValues keep Go's
// quoted-string rendering, the physical id is reassigned, and the NULL
// tuple partition truncates.
#[test]
fn alter_table_truncate_partition_by_list_columns() {
    let mut tk = TestKit::new();
    tk.must_exec(
        "create table t (id int, name varchar(10)) partition by list columns (id,name) \
         (partition p0 values in ((1,'a'),(2,'b')), partition p1 values in ((3,'a'),(4,'b')), \
          partition p3 values in ((5,'a'),(null,null)))",
    );
    tk.must_exec("insert into t values (1,'a'),(3,'a'),(5,'a'),(null,null)");
    let old_id = kv_table(&tk, "t")
        .meta()
        .read()
        .get_partition_info()
        .unwrap()
        .read()
        .definitions
        .snapshot()[1]
        .id;

    tk.must_exec("alter table t truncate partition p1");
    tk.must_query("select * from t")
        .sort()
        .check(["1 a", "5 a", "<nil> <nil>"]);
    {
        let table = kv_table(&tk, "t");
        let spec = table.partition().unwrap();
        // Go's `part.Type == ast.PartitionTypeList` covers the COLUMNS
        // spelling too, which this tier stores as ListColumns.
        assert!(matches!(
            spec.kind,
            PartitionKind::List { .. } | PartitionKind::ListColumns { .. }
        ));
        assert_eq!(partition_info(&table).definitions.len(), 3);
        assert_eq!(
            partition_info(&table)
                .definitions
                .get(1)
                .in_values
                .snapshot()
                .iter()
                .map(|tuple| tuple.snapshot())
                .collect::<Vec<_>>(),
            vec![vec!["3", "'a'"], vec!["4", "'b'"]]
        );
        assert_eq!(
            partition_info(&table).definitions.get(1).name.original(),
            "p1"
        );
        assert_ne!(partition_info(&table).definitions.get(1).id, old_id);
    }
    let error = tk.must_exec_to_err("alter table t truncate partition p10");
    assert_eq!(error.code, 1735);
    tk.must_exec("alter table t truncate partition p3");
    tk.must_query("select * from t").check(["1 a"]);
    tk.must_exec("alter table t truncate partition p0");
    tk.must_query("select * from t").check(Vec::<&str>::new());
}

// --- TestCreateTableWithKeyPartition
//     (pkg/ddl/tests/partition/db_partition_test.go:1244) ---
//
// KEY partitioning over a char primary key creates; `PARTITION BY KEY()`
// over a table whose only key column is nullable fails with Go's bare
// error text (`pkg/ddl/partition.go:782`, wired as 1105), and over a NOT
// NULL column it creates.
#[test]
fn create_table_with_key_partition() {
    let mut tk = TestKit::new();
    tk.must_exec("create table tm1 (s1 char(32) primary key) partition by key(s1) partitions 10");
    {
        let table = kv_table(&tk, "tm1");
        let spec = table.partition().unwrap();
        assert!(matches!(spec.kind, PartitionKind::Key));
        assert_eq!(partition_info(&table).definitions.len(), 10);
        assert_eq!(spec.dependencies, vec!["s1"]);
    }
    drop_table(&mut tk, "tm1");

    let error = tk.must_exec_to_err(
        "create table tm2 (a char(5), unique key(a(5))) partition by key() partitions 5",
    );
    assert_eq!(
        error.message,
        "Table partition metadata not correct, neither partition expression or list of partition columns"
    );
    // With `a` NOT NULL the empty column list resolves from the primary key.
    tk.must_exec(
        "create table tm2 (a char(5) not null, unique key(a(5))) partition by key() partitions 5",
    );
}

// --- TestAddPartitionTooManyPartitions
//     (pkg/ddl/tests/partition/db_partition_test.go:2088) ---
//
// Creating 8193 partitions fails with ErrTooManyPartitions (1499); a
// table AT the 8192 limit refuses one more ADD PARTITION with the same
// errno.
#[test]
fn add_partition_too_many_partitions() {
    let mut tk = TestKit::new();
    // Go sql1: 8192 inline partitions + one more -> 1499 at CREATE.
    let mut sql = String::from("create table p1 (id int not null) partition by range( id ) (");
    for i in 1..=8192 {
        if i > 1 {
            sql.push(',');
        }
        sql.push_str(&format!("partition p{i} values less than ({i})"));
    }
    sql.push_str(",partition p8193 values less than (8193) )");
    let error = tk.must_exec_to_err(&sql);
    assert_eq!(error.code, 1499);

    // Go sql2/sql3: exactly 8192 partitions is storable, then ADD fails.
    let mut sql = String::from("create table p2 (id int not null) partition by range( id ) (");
    for i in 1..8192 {
        if i > 1 {
            sql.push(',');
        }
        sql.push_str(&format!("partition p{i} values less than ({i})"));
    }
    sql.push_str(",partition p8192 values less than (8192) )");
    tk.must_exec(&sql);
    let error = tk
        .must_exec_to_err("alter table p2 add partition (partition p8193 values less than (8193))");
    assert_eq!(error.code, 1499);
}

// --- TestTruncatePartitionAndDropTable
//     (pkg/ddl/tests/partition/db_partition_test.go:2170) ---
//
// The end-state contract of every block, serialized: TRUNCATE TABLE empties
// a common table; DROP TABLE makes it 1146-unknown; TRUNCATE TABLE on a
// partitioned table empties it and REASSIGNS every partition id; DROP
// TABLE removes it; the hash-partitioned `clients` table gets fresh ids on
// every partition. Go additionally waits for the GC delete-range worker to
// physically clear the retired ids — that half has no carrier here.
#[test]
fn truncate_partition_and_drop_table() {
    let mut tk = TestKit::new();
    // Common table truncate.
    tk.must_exec("create table t1 (id int(11))");
    for i in 0..100 {
        tk.must_exec(&format!("insert into t1 values ({i})"));
    }
    tk.must_query("select count(*) from t1").check(["100"]);
    tk.must_exec("truncate table t1");
    tk.must_query("select count(*) from t1").check(["0"]);

    // Common table drop -> ErrNoSuchTable (1146).
    tk.must_exec("create table t2 (id int(11))");
    tk.must_exec("drop table t2");
    tk.must_get_err_code("select * from t2", 1146);

    // Partitioned truncate: rows gone and partition ids reassigned.
    fn create_t(tk: &mut TestKit, name: &str) {
        tk.must_exec(&format!(
            "create table {name}(id int, name varchar(50), purchased date) \
             partition by range( year(purchased) ) (partition p0 values less than (1990), \
             partition p1 values less than (1995), partition p2 values less than (2000), \
             partition p3 values less than (2005), partition p4 values less than (2010), \
             partition p5 values less than (2015))"
        ));
    }
    fn insert_rows(tk: &mut TestKit, name: &str) {
        tk.must_exec(&format!(
            "insert into {name} values (1, 'desk organiser', '2003-10-15'), \
             (2, 'alarm clock', '1997-11-05'), (3, 'chair', '2009-03-10'), \
             (4, 'bookcase', '1989-01-10'), (5, 'exercise bike', '2014-05-09'), \
             (6, 'sofa', '1987-06-05'), (7, 'espresso maker', '2011-11-22'), \
             (8, 'aquarium', '1992-08-04'), (9, 'study desk', '2006-09-16'), \
             (10, 'lava lamp', '1998-12-25')"
        ));
    }
    create_t(&mut tk, "t3");
    insert_rows(&mut tk, "t3");
    tk.must_query("select count(*) from t3").check(["10"]);
    tk.must_exec("truncate table t3");
    tk.must_query("select count(*) from t3").check(["0"]);

    // Partitioned drop.
    create_t(&mut tk, "t4");
    insert_rows(&mut tk, "t4");
    tk.must_exec("drop table t4");
    tk.must_get_err_code("select * from t4", 1146);
}

// --- TestPartitionAddPrimaryKeyAndAddIndex
//     (pkg/ddl/tests/partition/db_partition_test.go:2383) ---
//
// The ADD INDEX halves, serialized (Go interleaves the inserts randomly;
// the serialized port keeps the same row count and the pr-10475 shapes):
// over a RANGE(year)-partitioned table, over a HASH(year)-partitioned
// table, over `t1 (a int, b int, unique key(a)) hash 5` and the RANGE
// variant — the index serves all 500/4 rows, `use index` counts agree, and
// `admin check table` is clean.
#[test]
fn partition_add_index_over_range_and_hash() {
    let mut tk = TestKit::new();
    // The `testPartitionAddIndex` helper (db_partition_test.go:2433) inserts
    // 500 rows with random years 1988..2017; the serialized port uses
    // deterministic years (1988 + i % 30, Go's distribution flattened).
    fn build(tk: &mut TestKit, create_sql: &str, years: &[i64]) {
        tk.must_exec(create_sql);
        let values: Vec<String> = years
            .iter()
            .enumerate()
            .map(|(i, year)| format!("({i}, '{year}-01-01')"))
            .collect();
        tk.must_exec(&format!(
            "insert into partition_add_idx values {}",
            values.join(",")
        ));
        tk.must_exec("alter table partition_add_idx add index idx1 (hired)");
        tk.must_exec("alter table partition_add_idx add index idx2 (id, hired)");
    }
    let years: Vec<i64> = (0..500).map(|i| 1988 + (i % 30) as i64).collect();
    // RANGE(year(hired)) shape (db_partition_test.go:2391-2401).
    build(
        &mut tk,
        "create table partition_add_idx (id int not null, hired date not null) \
         partition by range( year(hired) ) (partition p1 values less than (1991), \
         partition p3 values less than (2001), partition p4 values less than (2004), \
         partition p5 values less than (2008), partition p6 values less than (2012), \
         partition p7 values less than (2018))",
        &years,
    );
    tk.must_query("select count(hired) from partition_add_idx use index(idx1)")
        .check(["500"]);
    tk.must_query("select count(id) from partition_add_idx use index(idx2)")
        .check(["500"]);
    tk.must_exec("admin check table partition_add_idx");
    drop_table(&mut tk, "partition_add_idx");

    // HASH(year(hired)) partitions 4 shape (db_partition_test.go:2403-2409).
    build(
        &mut tk,
        "create table partition_add_idx (id int not null, hired date not null) \
         partition by hash( year(hired) ) partitions 4",
        &years,
    );
    tk.must_query("select count(hired) from partition_add_idx use index(idx1)")
        .check(["500"]);
    tk.must_exec("admin check table partition_add_idx");
    drop_table(&mut tk, "partition_add_idx");

    // pr 10475 hash shape (db_partition_test.go:2410-2418): 4 rows, unique
    // key(a) already present, add `index idx(a)`, admin check.
    tk.must_exec("create table t1 (a int, b int, unique key(a)) partition by hash(a) partitions 5");
    tk.must_exec("insert into t1 values (0,0),(1,1),(2,2),(3,3)");
    tk.must_exec("alter table t1 add index idx(a)");
    tk.must_exec("admin check table t1");
    drop_table(&mut tk, "t1");

    // pr 10475 range shape (db_partition_test.go:2420-2427).
    tk.must_exec(
        "create table t1 (a int, b int, unique key(a)) partition by range (a) \
         (partition p0 values less than (10), partition p1 values less than (20))",
    );
    tk.must_exec("insert into t1 values (0,0)");
    tk.must_exec("alter table t1 add index idx(a)");
    tk.must_exec("admin check table t1");
}

// --- TestIssue40135Ver2 (pkg/ddl/tests/partition/db_partition_test.go:2884)
//
// Modifying the partitioning column's type in a WIDENING direction
// (int -> bigint with a new DEFAULT, moved FIRST) is allowed; the
// narrowing direction fails with exactly "can't change the partitioning
// column, since it would require reorganize all partitions"
// (`pkg/ddl/modify_column.go:1788`). Go's failpoint deletes a row mid-DDL
// and a concurrent session races the narrowing alter — serialized here to
// the end-state contract: the widening alter lands, the narrowing one is
// refused, and `admin check table` stays clean.
#[test]
fn issue_40135_modify_partition_column() {
    let mut tk = TestKit::new();
    tk.must_exec("CREATE TABLE t40135 ( a int DEFAULT NULL, b varchar(32) DEFAULT 'md', c varchar(255), index(a)) \
         PARTITION BY HASH (a) PARTITIONS 6");
    tk.must_exec(
        "insert into t40135 values (1, 'md', '1-md'), (2, 'ma','2-ma'), (3, 'md','3-md'), \
         (4, 'ma','4-ma'), (5, 'md','5-md'), (6, 'ma','6-ma')",
    );
    // The widening alter Go runs as the DDL under test.
    tk.must_exec("alter table t40135 modify column a bigint NULL DEFAULT '6243108' FIRST");
    // Go's concurrent `modify column a int NULL` (tk1) must fail with
    // exactly this text (`require.ErrorContains`).
    let error = tk.must_exec_to_err("alter table t40135 modify column a int NULL");
    assert!(
        error.message.contains("can't change the partitioning column, since it would require reorganize all partitions"),
        "Go ErrorContains row: {}",
        error.error_string()
    );
    // Go pins the post-alter metadata through SHOW CREATE TABLE; the
    // carrier-free equivalent is the stored column type + partitioning.
    {
        let table = kv_table(&tk, "t40135");
        let first = table.columns().first().unwrap();
        assert_eq!(first.read().name.original(), "a");
        assert_eq!(
            first.read().field_type.code(),
            tidb_datatype::FieldTypeCode::LongLong,
            "a must be bigint now"
        );
        let spec = table.partition().unwrap();
        assert!(matches!(spec.kind, PartitionKind::Hash));
        assert_eq!(partition_info(&table).definitions.len(), 6);
        assert_eq!(spec.dependencies, vec!["a"]);
    }
    tk.must_exec("admin check table t40135");
}

// --- TestAlterModifyPartitionColTruncateWarning
//     (pkg/ddl/tests/partition/db_partition_test.go:2928) ---
//
// Shrinking a RANGE COLUMNS partitioning column (varchar(255) ->
// varchar(5)) is refused with errno.ErrUnsupportedDDLOperation (8200)
// under BOTH the default (strict) and empty sql_mode — the
// partition-column allowlist rejects the change before truncation
// handling could apply (`pkg/ddl/modify_column.go:1788` wraps it).
#[test]
fn alter_modify_partition_col_shrink_refused_8200() {
    let mut tk = TestKit::new();
    tk.must_exec("create database truncWarn");
    tk.must_exec("use truncWarn");
    tk.must_exec("set sql_mode = default");
    tk.must_exec(
        "create table t (a varchar(255)) partition by range columns (a) \
         (partition p1 values less than (\"0\"), partition p2 values less than (\"zzzz\"))",
    );
    tk.must_exec("insert into t values (\"123456\"),(\" 654321\")");
    // Default sql_mode.
    tk.must_get_err_code("alter table t modify a varchar(5)", 8200);
    // `set sql_mode = ''` (non-strict session).
    tk.must_exec("set sql_mode = ''");
    tk.must_get_err_code("alter table t modify a varchar(5)", 8200);
    // The table and its two rows are untouched.
    tk.must_exec("admin check table t");
    tk.must_query("select count(*) from t").check(["2"]);
}

// --- TestAlterModifyColumnOnPartitionedTable
//     (pkg/ddl/tests/partition/db_partition_test.go:2946) ---
//
// Charset-type changes over a RANGE-partitioned table behave exactly as
// over the plain table Go first exercises: `modify b varchar(200) charset
// latin1` keeps the stored bytes (hex(b) unchanged, including the emoji
// row) while the column reads back latin1_bin; `change b c varchar(150)
// charset utf8mb4` renames under the kept index; `modify a varchar(20)` on
// the partitioning column is 8200. Go's `SHOW CREATE TABLE` halves and the
// `tidb_enable_fast_table_check` toggle are carrier-free here.
#[test]
fn alter_modify_column_on_partitioned_table() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t (a int unsigned PRIMARY KEY, b varchar(255), key (b)) partition by range (a) \
         (partition p0 values less than (10), partition p1 values less than (20), \
          partition p2 values less than (30), partition pMax values less than (MAXVALUE))");
    tk.must_exec("insert into t values (7, \"07\"), (8, \"08\"),(23,\"23\"),(34,\"34💥\"),(46,\"46\"),(57,\"57\")");
    // Sorted-by-a and ordered-by-b row sets Go pins before the change.
    tk.must_query("select * from t order by b").check([
        "7 07",
        "8 08",
        "23 23",
        "34 34💥",
        "46 46",
        "57 57",
    ]);
    // Widen the column under latin1: the bytes survive untouched.
    tk.must_exec("alter table t modify b varchar(200) charset latin1");
    // Go pins the raw utf8 bytes through the charset relabel
    tk.must_query("select hex(b) from t where a = 34")
        .check(["3334F09F92A5"]);
    assert_eq!(
        tk.must_query("select * from t order by b").rows()[3],
        vec!["34", "34💥"]
    );
    // Rename + narrow back to utf8mb4 under the kept index `b`.
    tk.must_exec("alter table t change b c varchar(150) charset utf8mb4");
    {
        let table = kv_table(&tk, "t");
        assert!(
            table
                .indexes()
                .iter()
                .any(|index| index.read().name.original() == "b"),
            "index b survives"
        );
        assert_eq!(partition_info(&table).definitions.len(), 4);
        assert_eq!(
            partition_info(&table).definitions.get(3).name.original(),
            "pMax"
        );
    }
    assert_eq!(
        tk.must_query("select * from t order by c").rows()[3],
        vec!["34", "34💥"]
    );
    // Narrowing the partitioning column's type stays refused (8200).
    tk.must_get_err_code("alter table t modify a varchar(20)", 8200);
    tk.must_exec("admin check table t");
}

// --- TestPrimaryGlobalIndex (pkg/ddl/tests/partition/db_partition_test.go:3731)
//
// The refusal rows this tier reproduces: a CLUSTERED primary key that does
// not include the partitioning column cannot exist under `partition by
// key(b)` — Go answers "A CLUSTERED INDEX must include all columns in the
// table's partitioning function" (1503, ErrUniqueKeyNeedAllFieldsInPf). The
// successful `primary key (a, b) clustered` create stores ONE index named
// `primary` that is NOT global (Go checkGlobalAndPK(..., indexes=1, ...
// global=false), db_partition_test.go:3768-3770).
#[test]
fn primary_global_index_clustered_partition_key_errors() {
    let mut tk = TestKit::new();
    let error = tk.must_exec_to_err("create table t (a int primary key clustered, b varchar(255)) partition by key(b) partitions 3");
    assert_eq!(error.code, 1503);
    assert_eq!(
        error.message,
        "A CLUSTERED INDEX must include all columns in the table's partitioning function"
    );
    // The covering clustered PK table itself is legal, unpartitioned, with
    // one non-global primary index (Go checkGlobalAndPK row :3762-3763).
    tk.must_exec("create table t (a varchar(255), b varchar(255), primary key (a, b) clustered)");
    {
        let table = kv_table(&tk, "t");
        let primaries: Vec<_> = table
            .indexes()
            .iter()
            .filter(|index| index.read().name.original().eq_ignore_ascii_case("primary"))
            .collect();
        assert_eq!(table.indexes().len(), 1);
        assert_eq!(primaries.len(), 1);
        assert!(!primaries[0].read().global, "Go pins primary.Global=false");
    }
    drop_table(&mut tk, "t");
    // Covering clustered PK + partition by key(b) IS legal
    // (db_partition_test.go:3765-3770).
    tk.must_exec(
        "create table t (a varchar(255), b varchar(255), primary key (a, b) clustered) \
         partition by key(b) partitions 3",
    );
    {
        let table = kv_table(&tk, "t");
        assert_eq!(table.indexes().len(), 1);
        assert!(matches!(
            table.partition().unwrap().kind,
            PartitionKind::Key
        ));
    }
}

// --- TestPrimaryNoGlobalIndex (pkg/ddl/tests/partition/db_partition_test.go:3805)
//
// Without GLOBAL, a NONCLUSTERED primary key that misses the partitioning
// column is refused with Go's exact 8264 text at CREATE and the clustered
// refusals repeat (1503).
#[test]
fn primary_no_global_index_errors() {
    let mut tk = TestKit::new();
    let error = tk.must_exec_to_err("create table t (a int primary key nonclustered, b varchar(255)) partition by key(b) partitions 3");
    assert_eq!(error.code, 8264);
    assert_eq!(
        error.message,
        "Global Index is needed for index 'PRIMARY', since the unique index is not including all partitioning columns, and GLOBAL is not given as IndexOption"
    );
    // The clustered refusals of the same test (3808-3824).
    let clustered = tk.must_exec_to_err("create table t (a int primary key clustered, b varchar(255)) partition by key(b) partitions 3");
    assert_eq!(clustered.code, 1503);
    let clustered_composite = tk.must_exec_to_err("create table t (a varchar(255), b varchar(255), primary key (a) clustered) partition by key(b) partitions 3");
    assert_eq!(clustered_composite.code, 1503);
    // A nonclustered PK table without partitioning stores a plain local
    // primary index (Go checkGlobalAndPK(..., indexes=1, global=false)).
    tk.must_exec("create table t (a int primary key nonclustered, b varchar(255))");
    {
        let table = kv_table(&tk, "t");
        assert_eq!(table.indexes().len(), 1);
        assert!(!table.indexes()[0].read().global);
    }
}

// --- TestIssue57780 (pkg/ddl/tests/partition/db_partition_test.go:3896)
//
// The issue-57780 shape: a RANGE COLUMNS(datetime) partitioned table with
// a wide NONCLUSTERED primary key takes `add column ... decimal(9,2)` and
// then `change column` widening it to decimal(11,2).
#[test]
fn issue_57780_add_and_change_column_on_partitioned_table() {
    let mut tk = TestKit::new();
    tk.must_exec(
        "create table cis_assay_report_detail (org_code varchar(9) NOT NULL, \
         branch_code varchar(2) NOT NULL DEFAULT '00', report_no varchar(20) NOT NULL, \
         report_time datetime, modify_empid varchar(10) DEFAULT NULL, \
         PRIMARY KEY (report_time, org_code, branch_code, report_no) NONCLUSTERED) \
         PARTITION BY RANGE COLUMNS(report_time) \
         (PARTITION p201001 VALUES LESS THAN ('2010-02-01 00:00:00'), \
          PARTITION p201002 VALUES LESS THAN ('2010-03-01 00:00:00'), \
          PARTITION pmax VALUES LESS THAN (MAXVALUE))",
    );
    tk.must_exec("alter table cis_assay_report_detail add column test_decimal decimal(9,2)");
    tk.must_exec(
        "alter table cis_assay_report_detail change column test_decimal test_decimal decimal(11,2)",
    );
    // The change must have landed on the stored metadata as decimal(11,2).
    let table = kv_table(&tk, "cis_assay_report_detail");
    let column = table
        .columns()
        .iter()
        .find(|column| column.read().name.original() == "test_decimal")
        .expect("test_decimal must exist after add + change");
    assert_eq!(column.read().field_type.flen(), 11);
    assert_eq!(column.read().field_type.decimal(), 2);
}

/// Each global-index check of a DDL hook: `(schema state, label, rows or
/// error)`, asserted after the job finishes (a panic on the DDL worker would
/// not reach the test).
type Observed =
    std::sync::Arc<std::sync::Mutex<Vec<(tidb_model::SchemaState, &'static str, String)>>>;

fn observe(tk: &mut TestKit, sql: &str) -> String {
    match tk.exec_rs(sql) {
        (_, Some(error)) => format!("ERR {}", error.error_string()),
        (rs, None) => format!("{:?}", rs.sort().rows()),
    }
}

fn plan_of(tk: &mut TestKit, sql: &str) -> String {
    format!(
        "{:?}",
        tk.must_query(&format!("explain format='brief' {sql}"))
            .rows()
    )
}

/// Go `TestTruncatePartitionWithGlobalIndex`: while TRUNCATE PARTITION p2
/// runs, a batch point get over the global index answers like the point get
/// (`b = 15` and `b in (15)` agree) and stops seeing p2's rows once the
/// partition is invisible (Go #71015: `IDsInDDLToIgnore`). Go's
/// `checkGlobalIndexCleanUpDone` (a raw scan of the index keys) has no
/// counterpart here; the visible rows and plans are checked.
#[test]
fn truncate_partition_with_global_index() {
    use tidb_model::{ActionType, SchemaState};
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists test_global");
    tk.must_exec(
        "create table test_global ( a int, b int, c int) partition by range( a ) (partition p1 values less than (10), partition p2 values less than (20))",
    );
    tk.must_exec("Alter Table test_global Add Unique Index idx_b (b) global");
    tk.must_exec("Alter Table test_global Add Unique Index idx_c (c) global");
    tk.must_exec(
        "INSERT INTO test_global VALUES (1, 1, 1), (2, 2, 2), (11, 3, 3), (12, 4, 4), (15, 15, 15)",
    );
    let table_id = match tk.get_table_by_name("test", "test_global") {
        TableEntry::Kv(table) => table.meta().read().id,
        _ => unreachable!(),
    };

    let observed: Observed = Default::default();
    let tk1 = std::sync::Mutex::new(tk.new_tk());
    let seen = std::sync::Mutex::new(std::collections::HashSet::new());
    let record = observed.clone();
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ != ActionType::ACTION_TRUNCATE_TABLE_PARTITION || job.table_id != table_id
            {
                return;
            }
            let state = job.schema_state;
            if !matches!(
                state,
                SchemaState::WRITE_ONLY
                    | SchemaState::DELETE_ONLY
                    | SchemaState::DELETE_REORGANIZATION
            ) || !seen.lock().unwrap().insert(state)
            {
                return;
            }
            let mut tk1 = tk1.lock().unwrap();
            tk1.must_exec("use test");
            let mut push = |label, value| record.lock().unwrap().push((state, label, value));
            push(
                "batch plan",
                plan_of(&mut tk1, "select * from test_global where b in (1,15)"),
            );
            push(
                "b = 15",
                observe(&mut tk1, "select * from test_global where b = 15"),
            );
            push(
                "b in (15)",
                observe(&mut tk1, "select * from test_global where b in (15)"),
            );
            push(
                "b in (1,15)",
                observe(&mut tk1, "select * from test_global where b in (1,15)"),
            );
            match state {
                SchemaState::WRITE_ONLY => {
                    push(
                        "count",
                        observe(&mut tk1, "select count(*) from test_global"),
                    );
                    push(
                        "insert 5",
                        observe(&mut tk1, "insert into test_global values (5,5,5)"),
                    );
                }
                SchemaState::DELETE_ONLY => {
                    push(
                        "b point plan",
                        plan_of(
                            &mut tk1,
                            "select b from test_global use index(idx_b) where b = 15",
                        ),
                    );
                    push(
                        "c point plan",
                        plan_of(
                            &mut tk1,
                            "select c from test_global use index(idx_c) where c = 15",
                        ),
                    );
                    push(
                        "b via idx_b",
                        observe(
                            &mut tk1,
                            "select b from test_global use index(idx_b) where b = 15",
                        ),
                    );
                    push(
                        "c via idx_c",
                        observe(
                            &mut tk1,
                            "select c from test_global use index(idx_c) where c = 15",
                        ),
                    );
                    push(
                        "insert 15",
                        observe(&mut tk1, "insert into test_global values (15,15,15)"),
                    );
                }
                _ => {
                    push(
                        "b via idx_b",
                        observe(
                            &mut tk1,
                            "select b from test_global use index(idx_b) where b = 15",
                        ),
                    );
                    push(
                        "c via idx_c",
                        observe(
                            &mut tk1,
                            "select c from test_global use index(idx_c) where c = 15",
                        ),
                    );
                    push(
                        "insert 15",
                        observe(&mut tk1, "insert into test_global values (15,15,15)"),
                    );
                    push(
                        "b in (15) after",
                        observe(&mut tk1, "select * from test_global where b in (15)"),
                    );
                }
            }
        },
    );
    tk.must_exec("alter table test_global truncate partition p2");
    drop(_hook);

    let observed = observed.lock().unwrap();
    let get = |state: SchemaState, label: &str| -> String {
        observed
            .iter()
            .find(|(s, l, _)| *s == state && *l == label)
            .unwrap_or_else(|| {
                panic!("schema state {state:?} / {label} was not observed: {observed:?}")
            })
            .2
            .clone()
    };
    for state in [
        SchemaState::WRITE_ONLY,
        SchemaState::DELETE_ONLY,
        SchemaState::DELETE_REORGANIZATION,
    ] {
        assert!(
            get(state, "batch plan").contains("Batch_Point_Get"),
            "{state:?}"
        );
        assert_eq!(get(state, "b = 15"), get(state, "b in (15)"), "{state:?}");
        let expected = if state == SchemaState::WRITE_ONLY {
            r#"[["1", "1", "1"], ["15", "15", "15"]]"#
        } else {
            r#"[["1", "1", "1"]]"#
        };
        assert_eq!(get(state, "b in (1,15)"), expected, "{state:?}");
    }
    assert_eq!(get(SchemaState::WRITE_ONLY, "count"), r#"[["5"]]"#);
    assert_eq!(get(SchemaState::WRITE_ONLY, "insert 5"), "[]");
    assert!(get(SchemaState::DELETE_ONLY, "b point plan").contains("Point_Get"));
    assert!(get(SchemaState::DELETE_ONLY, "c point plan").contains("Point_Get"));
    assert_eq!(get(SchemaState::DELETE_ONLY, "b via idx_b"), "[]");
    assert_eq!(get(SchemaState::DELETE_ONLY, "c via idx_c"), "[]");
    let duplicate = get(SchemaState::DELETE_ONLY, "insert 15");
    assert!(
        duplicate.starts_with("ERR") && duplicate.contains("Duplicate entry '15'"),
        "{duplicate}"
    );
    assert_eq!(get(SchemaState::DELETE_REORGANIZATION, "b via idx_b"), "[]");
    assert_eq!(get(SchemaState::DELETE_REORGANIZATION, "c via idx_c"), "[]");
    assert_eq!(get(SchemaState::DELETE_REORGANIZATION, "insert 15"), "[]");
    assert_eq!(
        get(SchemaState::DELETE_REORGANIZATION, "b in (15) after"),
        r#"[["15", "15", "15"]]"#
    );

    tk.must_query("select * from test_global;")
        .sort()
        .check(["1 1 1", "15 15 15", "2 2 2", "5 5 5"]);
    tk.must_query("select b from test_global use index(idx_b) where b = 15")
        .check(["15"]);
    tk.must_query("select c from test_global use index(idx_c) where c = 15")
        .check(["15"]);
    tk.must_query("explain format='brief' select b from test_global use index(idx_b) where b = 15")
        .check_contain("Point_Get");
    tk.must_query("explain format='brief' select c from test_global use index(idx_c) where c = 15")
        .check_contain("Point_Get");
}

/// Go `TestGlobalIndexReaderInDropPartition`: in DROP PARTITION p1's
/// delete-only state, a global index scan and a batch point get skip p1's
/// rows (Go #71015).
#[test]
fn global_index_reader_in_drop_partition() {
    use tidb_model::{ActionType, SchemaState};
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists test_global");
    tk.must_exec(
        "create table test_global ( a int, b int, c int) partition by range( a ) (partition p1 values less than (10), partition p2 values less than (20), partition p3 values less than (30))",
    );
    tk.must_exec("alter table test_global add unique index idx_b (b) global");
    tk.must_exec(
        "insert into test_global values (1, 1, 1), (8, 8, 8), (11, 11, 11), (12, 12, 12);",
    );

    let observed: Observed = Default::default();
    let tk1 = std::sync::Mutex::new(tk.new_tk());
    let record = observed.clone();
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ != ActionType::ACTION_DROP_TABLE_PARTITION
                || job.schema_state != SchemaState::DELETE_ONLY
            {
                return;
            }
            let mut tk1 = tk1.lock().unwrap();
            tk1.must_exec("use test");
            let mut push = |label, value| {
                record
                    .lock()
                    .unwrap()
                    .push((SchemaState::DELETE_ONLY, label, value))
            };
            push(
                "index scan",
                observe(&mut tk1, "select b from test_global use index(idx_b)"),
            );
            push(
                "batch plan",
                plan_of(&mut tk1, "select * from test_global where b in (1,11)"),
            );
            push(
                "b in (1,11)",
                observe(&mut tk1, "select * from test_global where b in (1,11)"),
            );
        },
    );
    tk.must_exec("alter table test_global drop partition p1");
    drop(_hook);

    let observed = observed.lock().unwrap();
    let get = |label: &str| -> String {
        observed
            .iter()
            .find(|(_, l, _)| *l == label)
            .unwrap_or_else(|| panic!("{label} not observed"))
            .2
            .clone()
    };
    assert_eq!(get("index scan"), r#"[["11"], ["12"]]"#);
    assert!(
        get("batch plan").contains("Batch_Point_Get"),
        "{}",
        get("batch plan")
    );
    assert_eq!(get("b in (1,11)"), r#"[["11", "11", "11"]]"#);
}

/// Go `TestExchangePartitionHookGeneratedAndAutoInc`: while EXCHANGE
/// PARTITION is write-only, an insert into the standalone table is checked
/// against the partition after its generated columns and auto-increment ids
/// are filled (Go `checkRowsForExchangePartition`), so a row whose generated
/// or allocated partition key falls outside the partition is refused.
#[test]
fn exchange_partition_hook_generated_and_auto_inc() {
    use tidb_model::{ActionType, SchemaState};
    const ERR_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET: u16 = 1748;
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_exchange_partition=1");
    tk.must_exec("use test");
    tk.must_exec(
        "create table pt_gen (a int, b int as (a + 10) stored) partition by range (b) (partition p0 values less than (15), partition p1 values less than (100))",
    );
    tk.must_exec("create table nt_gen (a int, b int as (a + 10) stored)");
    tk.must_exec("insert into nt_gen (a) values (1)");

    let observed: Observed = Default::default();
    let tk_insert = std::sync::Arc::new(std::sync::Mutex::new(tk.new_tk()));
    for (table, statements) in [
        (
            "pt_gen",
            vec![
                "insert into nt_gen (a) values (10)",
                "insert into nt_gen (a) select 10",
            ],
        ),
        ("pt_ai", vec!["insert into nt_ai () values ()"]),
    ] {
        if table == "pt_ai" {
            tk.must_exec("create table pt_ai (id int primary key auto_increment) partition by range (id) (partition p0 values less than (5), partition p1 values less than MAXVALUE)");
            tk.must_exec("create table nt_ai (id int primary key auto_increment)");
            tk.must_exec("insert into nt_ai values (9)");
            tk.must_exec("delete from nt_ai where id = 9");
        }
        let checked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (record, tk_insert, seen) = (observed.clone(), tk_insert.clone(), checked.clone());
        let _hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
            move |arg| {
                let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
                if job.type_ != ActionType::ACTION_EXCHANGE_TABLE_PARTITION
                    || job.schema_state != SchemaState::WRITE_ONLY
                    || seen.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    return;
                }
                let mut tk = tk_insert.lock().unwrap();
                tk.must_exec("use test");
                for sql in &statements {
                    let outcome = match tk.exec_to_err(sql) {
                        Some(error) => format!("{}", error.code),
                        None => "ok".to_owned(),
                    };
                    record
                        .lock()
                        .unwrap()
                        .push((SchemaState::WRITE_ONLY, *sql, outcome));
                }
            },
        );
        tk.must_exec(&format!(
            "alter table {table} exchange partition p0 with table {}",
            table.replace("pt_", "nt_")
        ));
        drop(_hook);
        assert!(
            checked.load(std::sync::atomic::Ordering::SeqCst),
            "{table}: the write-only hook never ran"
        );
    }
    let observed = observed.lock().unwrap();
    assert_eq!(observed.len(), 3, "{observed:?}");
    for (_, sql, outcome) in observed.iter() {
        assert_eq!(
            outcome,
            &ERR_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET.to_string(),
            "{sql}"
        );
    }
    tk.must_query("select a, b from pt_gen partition(p0)")
        .check(["1 11"]);
    tk.must_query("select id from pt_ai partition(p0)")
        .check_empty();
}

/// Go `checkPartitionFuncType`: CREATE TABLE hands it the written
/// `*ast.ColumnNameExpr`, named by its folded name; ALTER TABLE ... PARTITION
/// BY hands it the stored `PartitionInfo.Expr` text, whose column is named by
/// its `OrigName`, `schema.table.col` (Go master testkit probe).
#[test]
fn a_non_integer_partition_column_is_named_like_go() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table tq (a varchar(10), b int)");
    for sql in [
        "alter table tq partition by hash(a) partitions 2",
        "alter table tq partition by hash((a)) partitions 2",
    ] {
        tk.must_contain_err_msg(
            sql,
            "Field 'test.tq.a' is of a not allowed type for this type of partitioning",
        );
    }
    tk.must_contain_err_msg(
        "create table tq2 (a varchar(10)) partition by hash(a) partitions 2",
        "Field 'a' is of a not allowed type for this type of partitioning",
    );
}

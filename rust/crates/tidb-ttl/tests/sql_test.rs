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

//! Go `pkg/ttl/sqlbuilder/sql_test.go` (`package sqlbuilder_test`).
//!
//! Every expected statement is the upstream Go string literal verbatim; Go and
//! Rust spell these escapes identically.
//!
//! Two adaptations:
//! - Go re-parses each generated statement with `parser.New()` and walks the
//!   resulting AST to confirm the escaping round-trips. This workspace's parser
//!   is a separate crate whose AST has no `TableName`/`ValueExpr` nodes to walk,
//!   so `test_escape` keeps the golden-string half, which is what pins the
//!   escaping.
//! - `TestFormatSQLDatum` drives `testkit` to round-trip every value through a
//!   live TiDB session. That oracle has no counterpart here, so the ported test
//!   asserts `format_sql_datum`'s output directly for the same field types.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_ast::CiString;
use tidb_datatype::{Datum, FieldType, FieldTypeBuilder, FieldTypeCode, FieldTypeFlags};
use tidb_model::{ColumnInfo, GoShared, PartitionDefinition, TableInfo};
use tidb_timer::go_time::GoTime;
use tidb_ttl::sql_builder::{
    build_delete_sql, format_sql_datum, PhysicalTable, ScanQueryGenerator, SqlBuilder,
};

/// Go's `d(vs ...any)` helper.
enum Val {
    Str(String),
    Int(i64),
    Bytes(Vec<u8>),
}

impl From<&str> for Val {
    fn from(value: &str) -> Self {
        Self::Str(value.to_string())
    }
}

impl From<i32> for Val {
    fn from(value: i32) -> Self {
        Self::Int(i64::from(value))
    }
}

impl From<Vec<u8>> for Val {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

macro_rules! d {
    ($($value:expr),* $(,)?) => {
        // `Vec::from` rather than `vec![]`: at a borrowing call site clippy
        // reads the macro's `vec![]` as a needless allocation, but several
        // callers here do need an owned `Vec<Datum>`.
        Vec::from([$(match Val::from($value) {
            Val::Str(text) => Datum::new_string_datum(text.into_bytes()),
            Val::Int(number) => Datum::new_int(number),
            Val::Bytes(bytes) => Datum::new_bytes_datum(bytes),
        }),*])
    };
}

fn col(name: &str, field_type: FieldType) -> ColumnInfo {
    ColumnInfo {
        name: CiString::new(name),
        field_type,
        ..Default::default()
    }
}

fn table(name: &str) -> GoShared<TableInfo> {
    GoShared::new(TableInfo {
        name: CiString::new(name),
        ..Default::default()
    })
}

/// Go `time.UnixMilli(0).In(time.UTC)`.
fn epoch_utc() -> GoTime {
    GoTime::from_unix_milli(0).in_location(&tidb_timeutil::load_location("UTC").unwrap())
}

fn datetime() -> FieldType {
    FieldType::new(FieldTypeCode::Datetime)
}

/// Go's `result(last, n)`: `n` rows of which only the last carries a key.
fn result(last: Vec<Datum>, n: usize) -> Vec<Vec<Datum>> {
    let mut rows = vec![Vec::new(); n];
    rows[n - 1] = last;
    rows
}

/// Go `TestEscape`.
#[test]
fn test_escape() {
    let tb = PhysicalTable {
        schema: CiString::new("testp;\"';123`456"),
        table_info: table("tp\"';123`456"),
        key_columns: vec![col(
            "col1\"';123`456",
            FieldType::new(FieldTypeCode::String),
        )],
        time_column: Some(col("time\"';123`456", datetime())),
        partition_def: Some(PartitionDefinition {
            name: CiString::new("p1\"';123`456"),
            ..Default::default()
        }),
        ..Default::default()
    };

    let build_select = |datums: &[Datum]| -> String {
        let mut b = SqlBuilder::new(&tb);
        b.write_select().unwrap();
        b.write_common_condition(&tb.key_columns, ">", datums)
            .unwrap();
        b.write_expire_condition(&epoch_utc()).unwrap();
        b.build().unwrap()
    };

    let build_delete = |rows: &[Vec<Datum>]| -> String {
        let mut b = SqlBuilder::new(&tb);
        b.write_delete().unwrap();
        b.write_in_condition(&tb.key_columns, rows).unwrap();
        b.write_expire_condition(&epoch_utc()).unwrap();
        b.build().unwrap()
    };

    assert_eq!(
        build_select(&d!["key1'\";123`456\t\n\r"]),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `col1\"';123``456` FROM `testp;\"';123``456`.`tp\"';123``456` PARTITION(`p1\"';123``456`) WHERE `col1\"';123``456` > 'key1\\'\\\";123`456\t\\n\\r' AND `time\"';123``456` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    assert_eq!(
        build_delete(&[d!["key2'\";123`456\t\n\r"]]),
        "DELETE LOW_PRIORITY FROM `testp;\"';123``456`.`tp\"';123``456` PARTITION(`p1\"';123``456`) WHERE `col1\"';123``456` IN ('key2\\'\\\";123`456\t\\n\\r') AND `time\"';123``456` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    assert_eq!(
        build_delete(&[d!["key3'\";123`456\t\n\r"], d!["key4'`\""]]),
        "DELETE LOW_PRIORITY FROM `testp;\"';123``456`.`tp\"';123``456` PARTITION(`p1\"';123``456`) WHERE `col1\"';123``456` IN ('key3\\'\\\";123`456\t\\n\\r', 'key4\\'`\\\"') AND `time\"';123``456` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );
}

/// Go `TestSQLBuilder`.
#[test]
fn test_sql_builder() {
    let t1 = PhysicalTable {
        schema: CiString::new("test"),
        table_info: table("t1"),
        key_columns: vec![col("id", FieldType::new(FieldTypeCode::Varchar))],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    let t2 = PhysicalTable {
        schema: CiString::new("test2"),
        table_info: table("t2"),
        key_columns: vec![
            col("a", FieldType::new(FieldTypeCode::Varchar)),
            col("b", FieldType::new(FieldTypeCode::Int24)),
        ],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    let tp = PhysicalTable {
        schema: CiString::new("testp"),
        table_info: table("tp"),
        key_columns: t1.key_columns.clone(),
        time_column: t1.time_column.clone(),
        partition_def: Some(PartitionDefinition {
            name: CiString::new("p1"),
            ..Default::default()
        }),
        ..Default::default()
    };

    // test build select queries
    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1`"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_common_condition(&t1.key_columns, ">", &d!["a1"])
        .unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `id` > 'a1'"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_common_condition(&t1.key_columns, ">", &d!["a1"])
        .unwrap();
    b.write_common_condition(&t1.key_columns, "<=", &d!["c3"])
        .unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `id` > 'a1' AND `id` <= 'c3'"
    );

    let sh_loc = tidb_timeutil::load_location("Asia/Shanghai").unwrap();
    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_expire_condition(&GoTime::from_unix_milli(0).in_location(&sh_loc))
        .unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `time` < CAST('1970-01-01 08:00:00' AS DATETIME)"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_common_condition(&t1.key_columns, ">", &d!["a1"])
        .unwrap();
    b.write_common_condition(&t1.key_columns, "<=", &d!["c3"])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `id` > 'a1' AND `id` <= 'c3' AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_order_by(&t1.key_columns, false).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` ORDER BY `id` ASC"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_order_by(&t1.key_columns, true).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` ORDER BY `id` DESC"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_order_by(&t1.key_columns, false).unwrap();
    b.write_limit(128).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` ORDER BY `id` ASC LIMIT 128"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_common_condition(&t1.key_columns, ">", &d!["';``~?%\"\n"])
        .unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `id` > '\\';``~?%\\\"\\n'"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_select().unwrap();
    b.write_common_condition(&t1.key_columns, ">", &d!["a1';'"])
        .unwrap();
    b.write_common_condition(&t1.key_columns, "<=", &d!["a2\""])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    b.write_order_by(&t1.key_columns, false).unwrap();
    b.write_limit(128).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` WHERE `id` > 'a1\\';\\'' AND `id` <= 'a2\\\"' AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 128"
    );

    let mut b = SqlBuilder::new(&t2);
    b.write_select().unwrap();
    b.write_common_condition(&t2.key_columns, ">", &d!["x1", 20])
        .unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b` FROM `test2`.`t2` WHERE (`a`, `b`) > ('x1', 20)"
    );

    let mut b = SqlBuilder::new(&t2);
    b.write_select().unwrap();
    b.write_common_condition(&t2.key_columns, "<=", &d!["x2", 21])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    b.write_order_by(&t2.key_columns, false).unwrap();
    b.write_limit(100).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b` FROM `test2`.`t2` WHERE (`a`, `b`) <= ('x2', 21) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b` ASC LIMIT 100"
    );

    let mut b = SqlBuilder::new(&t2);
    b.write_select().unwrap();
    b.write_common_condition(&t2.key_columns[0..1], "=", &d!["x3"])
        .unwrap();
    b.write_common_condition(&t2.key_columns[1..2], ">", &d![31])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    b.write_order_by(&t2.key_columns, false).unwrap();
    b.write_limit(100).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b` FROM `test2`.`t2` WHERE `a` = 'x3' AND `b` > 31 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b` ASC LIMIT 100"
    );

    // test build delete queries
    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    assert_eq!(
        b.build().unwrap_err().to_string(),
        "expire condition not write"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    b.write_in_condition(&t1.key_columns, &[d!["a"]]).unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE `id` IN ('a') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    b.write_in_condition(&t1.key_columns, &[d!["a"], d!["b"]])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE `id` IN ('a', 'b') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    b.write_in_condition(&t2.key_columns, &[d!["a", 1]])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    b.write_limit(100).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE (`a`, `b`) IN (('a', 1)) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 100"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    b.write_in_condition(&t2.key_columns, &[d!["a", 1], d!["b", 2]])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    b.write_limit(100).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE (`a`, `b`) IN (('a', 1), ('b', 2)) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 100"
    );

    let mut b = SqlBuilder::new(&t1);
    b.write_delete().unwrap();
    b.write_in_condition(&t2.key_columns, &[d!["a", 1], d!["b", 2]])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE (`a`, `b`) IN (('a', 1), ('b', 2)) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    // test select partition table
    let mut b = SqlBuilder::new(&tp);
    b.write_select().unwrap();
    b.write_common_condition(&tp.key_columns, ">", &d!["a1"])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `testp`.`tp` PARTITION(`p1`) WHERE `id` > 'a1' AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );

    let mut b = SqlBuilder::new(&tp);
    b.write_delete().unwrap();
    b.write_in_condition(&tp.key_columns, &[d!["a"], d!["b"]])
        .unwrap();
    b.write_expire_condition(&epoch_utc()).unwrap();
    assert_eq!(
        b.build().unwrap(),
        "DELETE LOW_PRIORITY FROM `testp`.`tp` PARTITION(`p1`) WHERE `id` IN ('a', 'b') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME)"
    );
}

/// Go `TestExpireConditionPreservesTemporalSemanticsInUTCSession`
/// (43b113e85ce): TIMESTAMP compares against the instant, DATE and DATETIME
/// against the global-zone wall clock, both spelled so a UTC session keeps
/// them.
#[test]
fn test_expire_condition_preserves_temporal_semantics_in_utc_session() {
    let ny = tidb_timeutil::load_location("America/New_York").unwrap();
    let utc = tidb_timeutil::load_location("UTC").unwrap();
    // This instant is the second 01:15 during the New York DST fold.
    let expire = GoTime::date(2024, 11, 3, 6, 15, 0, 0, &utc).in_location(&ny);
    for (name, code, expect) in [
        (
            "timestamp",
            FieldTypeCode::Timestamp,
            format!("FROM_UNIXTIME({})", expire.unix()),
        ),
        (
            "datetime",
            FieldTypeCode::Datetime,
            "CAST('2024-11-03 01:15:00' AS DATETIME)".to_owned(),
        ),
        (
            "date",
            FieldTypeCode::Date,
            "CAST('2024-11-03 01:15:00' AS DATETIME)".to_owned(),
        ),
    ] {
        let tbl = PhysicalTable {
            schema: CiString::new("test"),
            table_info: table("t"),
            key_columns: vec![col("id", FieldType::new(FieldTypeCode::Long))],
            time_column: Some(col("expired_at", FieldType::new(code))),
            ..Default::default()
        };
        let mut b = SqlBuilder::new(&tbl);
        b.write_select().unwrap();
        b.write_expire_condition(&expire).unwrap();
        let sql = b.build().unwrap();
        assert!(
            sql.contains(&format!("`expired_at` < {expect}")),
            "{name}: {sql}"
        );
        tidb_parser::parse(&sql).unwrap_or_else(|err| panic!("{name}: {sql}: {err:?}"));
    }
}

/// Go `TestScanQueryGenerator`.
#[test]
fn test_scan_query_generator() {
    let t1 = PhysicalTable {
        schema: CiString::new("test"),
        table_info: table("t1"),
        key_columns: vec![col("id", FieldType::new(FieldTypeCode::Int24))],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    let t2 = PhysicalTable {
        schema: CiString::new("test2"),
        table_info: table("t2"),
        key_columns: vec![
            col("a", FieldType::new(FieldTypeCode::Int24)),
            col("b", FieldType::new(FieldTypeCode::Varchar)),
            col(
                "c",
                FieldTypeBuilder::new()
                    .with_code(FieldTypeCode::String)
                    .flags_set(FieldTypeFlags::BINARY)
                    .build(),
            ),
        ],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    struct Step {
        result: Option<Vec<Vec<Datum>>>,
        limit: i64,
        sql: &'static str,
    }

    struct Case {
        tbl: PhysicalTable,
        range_start: Vec<Datum>,
        range_end: Vec<Datum>,
        path: Vec<Step>,
    }

    let cases = vec![
        Case {
            tbl: t1.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 3, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3" },
                Step { result: None, limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t1.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 3, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3" },
                Step { result: Some(Vec::new()), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t1.clone(),
            range_start: d![1],
            range_end: d![100],
            path: vec![
                Step { result: None, limit: 3, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` >= 1 AND `id` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3" },
                Step { result: Some(result(d![10], 3)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` > 10 AND `id` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 5" },
                Step { result: Some(result(d![15], 4)), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t1.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 3, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3" },
                Step { result: Some(result(d![2], 3)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` > 2 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 5" },
                Step { result: Some(result(d![4], 5)), limit: 6, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` > 4 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 6" },
                Step { result: Some(result(d![7], 5)), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: None, limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: None, limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(Vec::new()), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: Vec::new(),
            range_end: Vec::new(),
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0xf0]], 4)), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: d![1, "x", vec![0x0e]],
            range_end: d![100, "z", vec![0xff]],
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` = 'x' AND `c` >= x'0e' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x1a]], 5)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` = 'x' AND `c` > x'1a' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x20]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` > 'x' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "y", vec![0x0a]], 5)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` = 'y' AND `c` > x'0a' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "y", vec![0x11]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` > 'y' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "z", vec![0x02]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` > 1 AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![3, "a", vec![0x01]], 5)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 3 AND `b` = 'a' AND `c` > x'01' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![3, "a", vec![0x11]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 3 AND `b` > 'a' AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![3, "c", vec![0x12]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` > 3 AND (`a`, `b`, `c`) < (100, 'z', x'ff') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![5, "e", vec![0xa1]], 4)), limit: 5, sql: "" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: d![1],
            range_end: d![100],
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` >= 1 AND `a` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x1a]], 5)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` = 'x' AND `c` > x'1a' AND `a` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x20]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` > 'x' AND `a` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "y", vec![0x0a]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` > 1 AND `a` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
            ],
        },
        Case {
            tbl: t2.clone(),
            range_start: d![1, "x"],
            range_end: d![100, "z"],
            path: vec![
                Step { result: None, limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` >= 'x' AND (`a`, `b`) < (100, 'z') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x1a]], 5)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` = 'x' AND `c` > x'1a' AND (`a`, `b`) < (100, 'z') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "x", vec![0x20]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` = 1 AND `b` > 'x' AND (`a`, `b`) < (100, 'z') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
                Step { result: Some(result(d![1, "y", vec![0x0a]], 4)), limit: 5, sql: "SELECT LOW_PRIORITY SQL_NO_CACHE `a`, `b`, `c` FROM `test2`.`t2` USE INDEX () WHERE `a` > 1 AND (`a`, `b`) < (100, 'z') AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `a`, `b`, `c` ASC LIMIT 5" },
            ],
        },
    ];

    for (i, case) in cases.iter().enumerate() {
        let mut generator =
            ScanQueryGenerator::new(&case.tbl, &epoch_utc(), &case.range_start, &case.range_end)
                .unwrap();
        for (j, step) in case.path.iter().enumerate() {
            let message = format!("{i}-{j}");
            let rows = step.result.clone().unwrap_or_default();
            let sql = generator.next_sql(&rows, step.limit).unwrap();
            assert_eq!(sql, step.sql, "{message}");
            assert_eq!(sql.is_empty(), generator.is_exhausted(), "{message}");
        }
    }
}

/// Go keeps a non-`nil` empty continuation key distinct from a `nil` key:
/// `setStack` clears the stack instead of resetting to the configured range
/// start. This is reachable through a result row carrying no key datums.
#[test]
fn test_scan_query_generator_preserves_empty_continuation_key() {
    let table = PhysicalTable {
        schema: CiString::new("test"),
        table_info: table("t1"),
        key_columns: vec![col("id", FieldType::new(FieldTypeCode::Int24))],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };
    let mut generator = ScanQueryGenerator::new(&table, &epoch_utc(), &d![1], &d![100]).unwrap();

    assert_eq!(
        generator.next_sql(&[], 3).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` >= 1 AND `id` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3"
    );
    let empty_key_results = vec![Vec::<Datum>::new(); 3];
    assert_eq!(
        generator.next_sql(&empty_key_results, 3).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `id` FROM `test`.`t1` USE INDEX () WHERE `id` < 100 AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `id` ASC LIMIT 3"
    );
}

/// Go `TestBuildDeleteSQL`.
#[test]
fn test_build_delete_sql() {
    let t1 = PhysicalTable {
        schema: CiString::new("test"),
        table_info: table("t1"),
        key_columns: vec![col("id", FieldType::new(FieldTypeCode::Int24))],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    let t2 = PhysicalTable {
        schema: CiString::new("test2"),
        table_info: table("t2"),
        key_columns: vec![
            col("a", FieldType::new(FieldTypeCode::Int24)),
            col("b", FieldType::new(FieldTypeCode::Varchar)),
        ],
        time_column: Some(col("time", datetime())),
        ..Default::default()
    };

    let cases: Vec<(&PhysicalTable, Vec<Vec<Datum>>, &str)> = vec![
        (
            &t1,
            vec![d![1]],
            "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE `id` IN (1) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 1",
        ),
        (
            &t1,
            vec![d![2], d![3], d![4]],
            "DELETE LOW_PRIORITY FROM `test`.`t1` WHERE `id` IN (2, 3, 4) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 3",
        ),
        (
            &t2,
            vec![d![1, "a"]],
            "DELETE LOW_PRIORITY FROM `test2`.`t2` WHERE (`a`, `b`) IN ((1, 'a')) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 1",
        ),
        (
            &t2,
            vec![d![1, "a"], d![2, "b"]],
            "DELETE LOW_PRIORITY FROM `test2`.`t2` WHERE (`a`, `b`) IN ((1, 'a'), (2, 'b')) AND `time` < CAST('1970-01-01 00:00:00' AS DATETIME) LIMIT 2",
        ),
    ];

    for (tbl, rows, expected) in cases {
        assert_eq!(
            build_delete_sql(tbl, &rows, &epoch_utc()).unwrap(),
            expected
        );
    }
}

/// Go `TestFormatSQLDatum`, minus its live-session oracle.
///
/// Go inserts each value through `testkit`, reads it back as a `Datum`, formats
/// it, and re-queries with the literal. Without a session this asserts the
/// formatter's output directly over the same field types: the escaped-text
/// branch, the hex branch for binary-flagged and blob columns, and the
/// value-expression fallback for numbers.
#[test]
fn test_format_sql_datum() {
    // varchar / char: escaped text, never hex.
    assert_eq!(
        format_sql_datum(
            &Datum::new_string_datum(b"aa';delete from t where 1;".to_vec()),
            &FieldType::new(FieldTypeCode::Varchar)
        )
        .unwrap(),
        "'aa\\';delete from t where 1;'"
    );
    assert_eq!(
        format_sql_datum(
            &Datum::new_string_datum("\n123".as_bytes().to_vec()),
            &FieldType::new(FieldTypeCode::String)
        )
        .unwrap(),
        "'\\n123'"
    );
    assert_eq!(
        format_sql_datum(
            &Datum::new_string_datum("你好👋".as_bytes().to_vec()),
            &FieldType::new(FieldTypeCode::Varchar)
        )
        .unwrap(),
        "'你好👋'"
    );

    // A binary-flagged string column takes the hex branch, so Go's test
    // asserts the `x'` prefix for it.
    let binary = FieldTypeBuilder::new()
        .with_code(FieldTypeCode::String)
        .flags_set(FieldTypeFlags::BINARY)
        .build();
    let formatted = format_sql_datum(
        &Datum::new_bytes_datum(vec![0xf1, 0xf2, 0xf3, 0xf4]),
        &binary,
    )
    .unwrap();
    assert!(formatted.starts_with("x'"));
    assert_eq!(formatted, "x'f1f2f3f4'");
    assert_eq!(
        format_sql_datum(
            &Datum::new_bytes_datum("你好👋".as_bytes().to_vec()),
            &binary
        )
        .unwrap(),
        "x'e4bda0e5a5bdf09f918b'"
    );
    assert_eq!(
        format_sql_datum(&Datum::new_bytes_datum(b"abcdef".to_vec()), &binary).unwrap(),
        "x'616263646566'"
    );

    // blob and bit likewise.
    assert_eq!(
        format_sql_datum(
            &Datum::new_bytes_datum(vec![0xf1, 0xf2]),
            &FieldType::new(FieldTypeCode::Blob)
        )
        .unwrap(),
        "x'f1f2'"
    );
    assert_eq!(
        format_sql_datum(
            &Datum::new_bytes_datum(vec![0x01]),
            &FieldType::new(FieldTypeCode::Bit)
        )
        .unwrap(),
        "x'01'"
    );

    // Numbers reach the value-expression fallback.
    assert_eq!(
        format_sql_datum(&Datum::new_int(-12), &FieldType::new(FieldTypeCode::Long)).unwrap(),
        "-12"
    );
    assert_eq!(
        format_sql_datum(&Datum::new_int(1), &FieldType::new(FieldTypeCode::Int24)).unwrap(),
        "1"
    );
    assert_eq!(
        format_sql_datum(
            &Datum::new_float32_from_f64(1.1),
            &FieldType::new(FieldTypeCode::Float)
        )
        .unwrap(),
        "1.1e+00"
    );
    assert_eq!(
        format_sql_datum(
            &Datum::new_real(1.1),
            &FieldType::new(FieldTypeCode::Double)
        )
        .unwrap(),
        "1.1e+00"
    );
}

fn time_datum(unix: i64) -> Datum {
    use chrono::{Datelike, Timelike};
    let value = chrono::DateTime::from_timestamp(unix, 0)
        .unwrap()
        .naive_utc();
    Datum::Time(
        tidb_datatype::Time::new(
            tidb_datatype::CoreTime::from_date(
                value.year() as u16,
                value.month() as u8,
                value.day() as u8,
                value.hour() as u8,
                value.minute() as u8,
                value.second() as u8,
                0,
            ),
            tidb_datatype::TimeType::DateTime,
            0,
        )
        .unwrap(),
    )
}

fn index_info(
    name: &str,
    unique: bool,
    columns: &[(&str, i64)],
) -> GoShared<tidb_model::IndexInfo> {
    GoShared::new(tidb_model::IndexInfo {
        name: CiString::new(name),
        state: tidb_model::SchemaState::PUBLIC,
        unique,
        columns: tidb_model::GoSharedPointerSlice::from_handles(
            columns
                .iter()
                .map(|(name, offset)| {
                    Some(GoShared::new(tidb_model::IndexColumn {
                        name: CiString::new(*name),
                        offset: *offset,
                        length: -1,
                        ..Default::default()
                    }))
                })
                .collect(),
        ),
        ..Default::default()
    })
}

/// Go master `TestIndexScanQueryGenerator` (c5c97d97a64).
#[test]
fn test_index_scan_query_generator() {
    let mut id_col = col("id", FieldType::new(FieldTypeCode::Int24));
    id_col.id = 1;
    let mut time_col = col("created_time", datetime());
    time_col.id = 2;
    let mut status_col = col("status", FieldType::new(FieldTypeCode::Varchar));
    status_col.id = 3;
    let table_with = |columns: Vec<ColumnInfo>| PhysicalTable {
        schema: CiString::new("test"),
        table_info: GoShared::new(TableInfo {
            name: CiString::new("t1"),
            columns: tidb_model::GoSharedPointerSlice::from_handles(
                columns
                    .into_iter()
                    .map(|column| Some(GoShared::new(column)))
                    .collect(),
            ),
            ..Default::default()
        }),
        key_columns: vec![id_col.clone()],
        key_column_types: vec![id_col.field_type.clone()],
        time_column: Some(time_col.clone()),
        ..Default::default()
    };
    let t1 = table_with(vec![id_col.clone(), time_col.clone()]);
    let index = index_info("idx_created", false, &[("created_time", 1)]);
    let expire = &epoch_utc();

    let invalid_range = d![1, 2];
    assert_eq!(
        ScanQueryGenerator::new_index_scan(&t1, expire, &invalid_range, &[], Some(&index))
            .err()
            .unwrap()
            .0,
        "invalid index scan range start length: 2, expected at most 1"
    );
    assert_eq!(
        ScanQueryGenerator::new_index_scan(&t1, expire, &[], &invalid_range, Some(&index))
            .err()
            .unwrap()
            .0,
        "invalid index scan range end length: 2, expected at most 1"
    );

    let mut g = ScanQueryGenerator::new_index_scan(&t1, expire, &[], &[], Some(&index)).unwrap();
    assert_eq!(
        g.next_sql(&[], 3).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created`) WHERE `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `id` ASC LIMIT 3"
    );
    let continue_result = vec![
        vec![time_datum(0), Datum::new_int(5)],
        vec![time_datum(0), Datum::new_int(10)],
        vec![time_datum(0), Datum::new_int(15)],
    ];
    assert_eq!(
        g.next_sql(&continue_result, 5).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created`) WHERE `created_time` = '1970-01-01 00:00:00' AND `id` > 15 AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `id` ASC LIMIT 5"
    );
    // A short page exhausts the current prefix and pops to the preceding column.
    assert_eq!(
        g.next_sql(&continue_result[0..1], 5).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created`) WHERE `created_time` > '1970-01-01 00:00:00' AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `id` ASC LIMIT 5"
    );
    // A short page at the first column exhausts the scan.
    assert_eq!(g.next_sql(&continue_result[0..1], 5).unwrap(), "");
    assert!(g.is_exhausted());

    let mut g = ScanQueryGenerator::new_index_scan(
        &t1,
        expire,
        &[time_datum(0)],
        &[time_datum(100)],
        Some(&index),
    )
    .unwrap();
    assert_eq!(
        g.next_sql(&[], 5).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created`) WHERE `created_time` >= '1970-01-01 00:00:00' AND `created_time` < '1970-01-01 00:01:40' AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `id` ASC LIMIT 5"
    );

    let unique_index = index_info("uidx_created", true, &[("created_time", 1)]);
    let mut g =
        ScanQueryGenerator::new_index_scan(&t1, expire, &[], &[], Some(&unique_index)).unwrap();
    assert_eq!(
        g.next_sql(&[], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`uidx_created`) WHERE `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time` ASC LIMIT 1"
    );
    assert_eq!(
        g.next_sql(&continue_result[..1], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `id` FROM `test`.`t1` FORCE INDEX(`uidx_created`) WHERE `created_time` > '1970-01-01 00:00:00' AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time` ASC LIMIT 1"
    );

    let unique_composite = index_info(
        "uidx_created_status",
        true,
        &[("created_time", 1), ("status", 2)],
    );
    let t1 = table_with(vec![id_col.clone(), time_col.clone(), status_col.clone()]);
    assert!(
        ScanQueryGenerator::new_index_scan(&t1, expire, &[], &[], Some(&unique_composite)).is_err()
    );

    let mut not_null_status = status_col.clone();
    not_null_status
        .field_type
        .add_flags(FieldTypeFlags::NOT_NULL);
    let t1_not_null = table_with(vec![id_col.clone(), time_col.clone(), not_null_status]);
    let mut g =
        ScanQueryGenerator::new_index_scan(&t1_not_null, expire, &[], &[], Some(&unique_composite))
            .unwrap();
    assert_eq!(
        g.next_sql(&[], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `status`, `id` FROM `test`.`t1` FORCE INDEX(`uidx_created_status`) WHERE `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `status` ASC LIMIT 1"
    );
    let unique_boundary_rows = vec![vec![
        time_datum(0),
        Datum::new_string_datum(b"ready".to_vec()),
        Datum::new_int(1),
    ]];
    assert_eq!(
        g.next_sql(&unique_boundary_rows, 3).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `status`, `id` FROM `test`.`t1` FORCE INDEX(`uidx_created_status`) WHERE `created_time` = '1970-01-01 00:00:00' AND `status` > 'ready' AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `status` ASC LIMIT 3"
    );

    let boundary_rows = vec![
        vec![time_datum(0), Datum::Null, Datum::new_int(1)],
        vec![time_datum(0), Datum::Null, Datum::new_int(2)],
        vec![time_datum(0), Datum::Null, Datum::new_int(3)],
    ];
    let non_unique_composite = index_info(
        "idx_created_status",
        false,
        &[("created_time", 1), ("status", 2)],
    );
    let mut g =
        ScanQueryGenerator::new_index_scan(&t1, expire, &[], &[], Some(&non_unique_composite))
            .unwrap();
    g.next_sql(&[], 1).unwrap();
    assert_eq!(
        g.next_sql(&boundary_rows[..1], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `status`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created_status`) WHERE `created_time` = '1970-01-01 00:00:00' AND `status` IS NULL AND `id` > 1 AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `status`, `id` ASC LIMIT 1"
    );
    // Exhaust the NULL status prefix and advance to the first non-NULL status.
    assert_eq!(
        g.next_sql(&[], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `status`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created_status`) WHERE `created_time` = '1970-01-01 00:00:00' AND `status` IS NOT NULL AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `status`, `id` ASC LIMIT 1"
    );
    // Exhaust the timestamp prefix and advance to the next timestamp.
    assert_eq!(
        g.next_sql(&[], 1).unwrap(),
        "SELECT LOW_PRIORITY SQL_NO_CACHE `created_time`, `status`, `id` FROM `test`.`t1` FORCE INDEX(`idx_created_status`) WHERE `created_time` > '1970-01-01 00:00:00' AND `created_time` < CAST('1970-01-01 00:00:00' AS DATETIME) ORDER BY `created_time`, `status`, `id` ASC LIMIT 1"
    );
    assert_eq!(g.next_sql(&[], 1).unwrap(), "");
    assert!(g.is_exhausted());
}

/// Go master c5c97d97a64's `TestFormatSQLDatum` addition: a NULL datum is
/// written as the NULL keyword for every field type.
#[test]
fn test_format_sql_datum_null() {
    for code in [
        FieldTypeCode::Long,
        FieldTypeCode::Varchar,
        FieldTypeCode::Blob,
        FieldTypeCode::Datetime,
    ] {
        assert_eq!(
            format_sql_datum(&Datum::Null, &FieldType::new(code)).unwrap(),
            "NULL"
        );
    }
}

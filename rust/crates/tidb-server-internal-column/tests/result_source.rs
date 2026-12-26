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

#![allow(missing_docs)]

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_charset::Collation;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{
    BinaryJSON, CoreTime, Datum, Decimal, FieldType, FieldTypeCode, MySqlDuration, MysqlEnum,
    MysqlSet, Time, TimeType, VectorFloat32,
};
use tidb_format_textrow::result_encoder::{ResultEncoder, GBK_DEFAULT_COLLATION_ID};
use tidb_format_textrow::{
    NOT_FIXED_DECIMAL, TYPE_DATE, TYPE_DATETIME, TYPE_DOUBLE, TYPE_DURATION, TYPE_FLOAT,
    TYPE_GEOMETRY, TYPE_INT24, TYPE_LONG, TYPE_LONGLONG, TYPE_NEW_DECIMAL, TYPE_NULL, TYPE_SHORT,
    TYPE_TIMESTAMP, TYPE_TINY, TYPE_YEAR, UNSIGNED_FLAG,
};
use tidb_server_internal_column::{
    dump_binary_bigint_row, dump_binary_row, dump_column, dump_column_with_default, dump_flag,
    dump_text_row, dump_type, ColumnDefault, ColumnInfo, BINARY_DEFAULT_COLLATION_ID,
    DEFAULT_COLLATION_ID, TYPE_BIT, TYPE_BLOB, TYPE_ENUM, TYPE_JSON, TYPE_LONG_BLOB, TYPE_NEW_DATE,
    TYPE_SET, TYPE_STRING, TYPE_TIDB_VECTOR_FLOAT32, TYPE_TINY_BLOB, TYPE_VARCHAR,
};
use tidb_server_internal_dump::NULL_MARKER;

fn source_column(default_value: Option<ColumnDefault>) -> ColumnInfo {
    ColumnInfo {
        schema: "testSchema".into(),
        table: "testTable".into(),
        org_table: "testOrgTable".into(),
        name: "testName".into(),
        org_name: "testOrgName".into(),
        column_length: 1,
        charset: 106,
        flag: 0,
        decimal: 1,
        type_code: TYPE_NEW_DATE,
        default_value,
    }
}

#[test]
fn test_dump_column() {
    let mut got = Vec::new();
    dump_column(
        &mut got,
        &source_column(Some(ColumnDefault::Bytes(vec![5, 2]))),
        &ResultEncoder::null(),
    );
    let expected = vec![
        0x03, b'd', b'e', b'f', 0x0a, b't', b'e', b's', b't', b'S', b'c', b'h', b'e', b'm', b'a',
        0x09, b't', b'e', b's', b't', b'T', b'a', b'b', b'l', b'e', 0x0c, b't', b'e', b's', b't',
        b'O', b'r', b'g', b'T', b'a', b'b', b'l', b'e', 0x08, b't', b'e', b's', b't', b'N', b'a',
        b'm', b'e', 0x0b, b't', b'e', b's', b't', b'O', b'r', b'g', b'N', b'a', b'm', b'e', 0x0c,
        0x6a, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0e, 0x00, 0x00, 0x01, 0x00, 0x00,
    ];
    assert_eq!(got, expected);

    assert_eq!(dump_flag(TYPE_SET, 0), 1 << 11);
    assert_eq!(dump_flag(TYPE_ENUM, 0), 1 << 8);
    assert_eq!(dump_flag(TYPE_STRING, 0), 0);
    assert_eq!(dump_type(TYPE_SET), TYPE_STRING);
    assert_eq!(dump_type(TYPE_ENUM), TYPE_STRING);
    assert_eq!(dump_type(TYPE_NEW_DATE), TYPE_NEW_DATE);
}

#[test]
fn test_dump_column_with_default() {
    let mut got = Vec::new();
    dump_column_with_default(
        &mut got,
        &source_column(Some(ColumnDefault::Text("test".to_owned()))),
        &ResultEncoder::null(),
    );
    let mut expected = vec![
        0x03, b'd', b'e', b'f', 0x0a, b't', b'e', b's', b't', b'S', b'c', b'h', b'e', b'm', b'a',
        0x09, b't', b'e', b's', b't', b'T', b'a', b'b', b'l', b'e', 0x0c, b't', b'e', b's', b't',
        b'O', b'r', b'g', b'T', b'a', b'b', b'l', b'e', 0x08, b't', b'e', b's', b't', b'N', b'a',
        b'm', b'e', 0x0b, b't', b'e', b's', b't', b'O', b'r', b'g', b'N', b'a', b'm', b'e', 0x0c,
        0x6a, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0e, 0x00, 0x00, 0x01, 0x00, 0x00,
    ];
    expected.extend_from_slice(&[0x04, b't', b'e', b's', b't']);
    assert_eq!(got, expected);
}

#[test]
fn test_column_name_limit() {
    let mut column = source_column(None);
    column.name = "a".repeat(300).into();
    let mut got = Vec::new();
    dump_column(&mut got, &column, &ResultEncoder::null());

    let mut expected = vec![
        0x03, b'd', b'e', b'f', 0x0a, b't', b'e', b's', b't', b'S', b'c', b'h', b'e', b'm', b'a',
        0x09, b't', b'e', b's', b't', b'T', b'a', b'b', b'l', b'e', 0x0c, b't', b'e', b's', b't',
        b'O', b'r', b'g', b'T', b'a', b'b', b'l', b'e', 0xfc, 0x00, 0x01,
    ];
    expected.extend(std::iter::repeat_n(b'a', 256));
    expected.extend_from_slice(&[
        0x0b, b't', b'e', b's', b't', b'O', b'r', b'g', b'N', b'a', b'm', b'e', 0x0c, 0x6a, 0x00,
        0x01, 0x00, 0x00, 0x00, 0x0e, 0x00, 0x00, 0x01, 0x00, 0x00,
    ]);
    assert_eq!(got, expected);
}

/// The one row of `values`, in columns of `types`.
fn chunk_of(types: &[u8], values: &[Datum]) -> Chunk {
    let types: Vec<_> = types
        .iter()
        .map(|code| FieldType::new(FieldTypeCode::from_mysql_type(*code)))
        .collect();
    let mut chunk = Chunk::new(&types, 1, 1);
    for (index, value) in values.iter().enumerate() {
        chunk.append_datum(index, value);
    }
    chunk
}

/// Go `Info{Type: type_code}`.
fn typed_column(type_code: u8) -> ColumnInfo {
    ColumnInfo {
        type_code,
        ..ColumnInfo::default()
    }
}

/// Go `TestDumpTextValue`. Its columns have no character set.
#[test]
fn test_dump_text_value() {
    let dump = |column: &ColumnInfo, encoder: &str, value: Datum| {
        let mut row = Vec::new();
        dump_text_row(
            &mut row,
            std::slice::from_ref(column),
            chunk_of(&[column.type_code], &[value]).get_row(0),
            &mut ResultEncoder::new(encoder),
        )
        .unwrap();
        row
    };
    let string = |bytes: &[u8]| {
        let mut row = vec![bytes.len() as u8];
        row.extend_from_slice(bytes);
        row
    };
    let mut column = typed_column(TYPE_LONGLONG);
    column.decimal = NOT_FIXED_DECIMAL;
    assert_eq!(dump(&column, "utf8mb4", Datum::Null), [NULL_MARKER]);
    assert_eq!(dump(&column, "utf8mb4", Datum::Int(10)), string(b"10"));
    assert_eq!(dump(&column, "utf8mb4", Datum::UInt(11)), string(b"11"));
    column.flag |= UNSIGNED_FLAG;
    assert_eq!(dump(&column, "utf8mb4", Datum::UInt(11)), string(b"11"));

    for (type_code, value, decimal, text) in [
        (TYPE_FLOAT, Datum::Float32(1.2), 1, "1.2"),
        (TYPE_FLOAT, Datum::Float32(1.2), 2, "1.20"),
        (TYPE_DOUBLE, Datum::Real(2.2), 1, "2.2"),
        (TYPE_DOUBLE, Datum::Real(2.2), 2, "2.20"),
    ] {
        column.type_code = type_code;
        column.decimal = decimal;
        assert_eq!(dump(&column, "utf8mb4", value), string(text.as_bytes()));
    }
    column.type_code = TYPE_BLOB;
    assert_eq!(dump(&column, "utf8mb4", Datum::Bytes(b"foo".to_vec())), string(b"foo"));
    column.type_code = TYPE_VARCHAR;
    assert_eq!(dump(&column, "utf8mb4", Datum::new_string_datum("bar")), string(b"bar"));

    let one = Datum::new_string_datum("一");
    assert_eq!(dump(&column, "gbk", one.clone()), string(&[0xd2, 0xbb]));
    column.charset = GBK_DEFAULT_COLLATION_ID;
    assert_eq!(dump(&column, "binary", one), string(&[0xd2, 0xbb]));

    // A long value keeps its bytes behind the longer length prefixes.
    for (length, prefix) in [
        (0_usize, vec![0]),
        (250, vec![250]),
        (251, vec![0xfc, 251, 0]),
        (0x1_0000, vec![0xfd, 0, 0, 1]),
    ] {
        let value = vec![b'x'; length];
        let mut row = prefix;
        row.extend_from_slice(&value);
        assert_eq!(dump(&column, "utf8mb4", Datum::Bytes(value)), row);
    }
}

/// Go's `default:` arms answer ErrInvalidType for a value; NULL is written
/// before the type is looked at.
#[test]
fn a_value_of_an_unsupported_type_is_refused_by_both_protocols() {
    let columns = [typed_column(TYPE_GEOMETRY)];
    for binary in [false, true] {
        let dump = |value: Datum| {
            let mut row = Vec::new();
            let chunk = chunk_of(&[TYPE_VARCHAR], &[value]);
            let encoder = &mut ResultEncoder::null();
            if binary {
                dump_binary_row(&mut row, &columns, chunk.get_row(0), encoder)
            } else {
                dump_text_row(&mut row, &columns, chunk.get_row(0), encoder)
            }
            .map(|()| row)
        };
        assert!(dump(Datum::Null).is_ok());
        let error = dump(Datum::new_string_datum("x")).unwrap_err();
        assert_eq!(error.code, tidb_errno::errcode::ErrInvalidType, "binary {binary}");
        assert_eq!(error.message, "invalid type 255");
    }
}

/// Every row here is what Go's `column.DumpBinaryRow` wrote for a `chunk.Row`
/// of these values.
#[test]
fn binary_rows_match_go_dump_binary_row() {
    const HOUR: i64 = 3600;
    let time = |core, kind| Datum::Time(Time::new(core, kind, 6).expect("time"));
    let at = CoreTime::from_date;
    let duration = |nanoseconds| {
        Datum::Duration(MySqlDuration::from_nanoseconds(nanoseconds, 6).expect("duration"))
    };
    let seconds = |seconds: i64| duration(seconds * 1_000_000_000);
    let bytes = |bytes: &[u8]| Datum::Bytes(bytes.to_vec());
    use TimeType::{Date, DateTime, Timestamp};
    let cases: Vec<(&str, Vec<u8>, Vec<Datum>)> = vec![
        ("datetime_micros", vec![TYPE_DATETIME], vec![time(at(2017, 1, 5, 23, 59, 59, 575_601), DateTime)]),
        ("datetime_seconds", vec![TYPE_DATETIME], vec![time(at(2017, 1, 5, 23, 59, 59, 0), DateTime)]),
        ("datetime_midnight", vec![TYPE_DATETIME], vec![time(at(2017, 1, 5, 0, 0, 0, 0), DateTime)]),
        ("datetime_zero", vec![TYPE_DATETIME], vec![time(CoreTime::default(), DateTime)]),
        ("timestamp_micros", vec![TYPE_TIMESTAMP], vec![time(at(2020, 6, 15, 12, 34, 56, 1), Timestamp)]),
        ("date_plain", vec![TYPE_DATE], vec![time(at(2020, 6, 15, 0, 0, 0, 0), Date)]),
        ("date_zero", vec![TYPE_DATE], vec![time(CoreTime::default(), Date)]),
        ("duration_zero", vec![TYPE_DURATION], vec![seconds(0)]),
        ("duration_neg_1ns", vec![TYPE_DURATION], vec![duration(-1)]),
        ("duration_1d2h3m4s", vec![TYPE_DURATION], vec![seconds(26 * HOUR + 3 * 60 + 4)]),
        ("duration_2s", vec![TYPE_DURATION], vec![seconds(2)]),
        ("duration_micros", vec![TYPE_DURATION], vec![duration((HOUR + 123) * 1_000_000_000 + 456_789_000)]),
        ("duration_negative", vec![TYPE_DURATION], vec![seconds(-(10 * HOUR + 20 * 60 + 30))]),
        ("blob", vec![TYPE_BLOB], vec![bytes(b"hello blob")]),
        ("tiny_blob", vec![TYPE_TINY_BLOB], vec![bytes(b"tiny")]),
        ("long_blob", vec![TYPE_LONG_BLOB], vec![bytes(b"long")]),
        ("bit", vec![TYPE_BIT], vec![bytes(&[1, 2])]),
        ("enum", vec![TYPE_ENUM], vec![Datum::new_enum(MysqlEnum::new("green", 2), Collation::DEFAULT)]),
        ("set", vec![TYPE_SET], vec![Datum::new_set(MysqlSet::new("a,c", 5), Collation::DEFAULT)]),
        ("json", vec![TYPE_JSON], vec![Datum::Json(BinaryJSON::parse(r#"{"a": [1, 2]}"#).unwrap())]),
        (
            "mixed_row",
            vec![TYPE_LONGLONG, TYPE_DATETIME, TYPE_DURATION, TYPE_BLOB],
            vec![Datum::Int(7), time(at(1999, 12, 31, 23, 59, 58, 0), DateTime), seconds(90), bytes(b"tail")],
        ),
        (
            "mixed_row_nulls",
            vec![TYPE_LONGLONG, TYPE_DATETIME, TYPE_DURATION, TYPE_BLOB],
            vec![Datum::Int(7), Datum::Null, seconds(90), Datum::Null],
        ),
    ];
    let fixture = include_str!("../../../difftests/gobinaryrow/go_binary_rows.txt");
    let expected: std::collections::HashMap<_, _> = fixture
        .lines()
        .filter_map(|line| line.split_once(' '))
        .collect();
    assert_eq!(cases.len(), expected.len(), "every Go row is compared");
    for (name, types, values) in cases {
        let row: String = binary_row(&types, &values).iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(row, expected[name], "{name}");
    }
}

fn binary_row(types: &[u8], values: &[Datum]) -> Vec<u8> {
    let columns: Vec<_> = types.iter().map(|code| typed_column(*code)).collect();
    let mut row = Vec::new();
    dump_binary_row(
        &mut row,
        &columns,
        chunk_of(types, values).get_row(0),
        &mut ResultEncoder::null(),
    )
    .unwrap();
    row
}

/// The numeric arms of `DumpBinaryRow`: each type's width, cut from the
/// value as Go's conversions cut it.
#[test]
fn numbers_have_their_types_width_in_a_binary_row() {
    let f32_bits = 1.5_f32.to_bits().to_le_bytes();
    let f64_bits = 1.5_f64.to_bits().to_le_bytes();
    let cases: [(u8, Datum, &[u8]); 12] = [
        (TYPE_TINY, Datum::Int(-1), &[0xff]),
        (TYPE_TINY, Datum::Int(300), &[0x2c]),
        (TYPE_SHORT, Datum::Int(-1), &[0xff; 2]),
        (TYPE_YEAR, Datum::Int(1984), &[0xc0, 0x07]),
        (TYPE_INT24, Datum::Int(-1), &[0xff; 4]),
        (TYPE_LONG, Datum::Int(-1), &[0xff; 4]),
        (TYPE_LONGLONG, Datum::Int(-1), &[0xff; 8]),
        (TYPE_FLOAT, Datum::Float32(1.5), &f32_bits),
        (TYPE_DOUBLE, Datum::Real(1.5), &f64_bits),
        (TYPE_NEW_DECIMAL, Datum::Decimal(Decimal::from_literal("010.500")), b"\x0610.500"),
        (TYPE_NEW_DECIMAL, Datum::Decimal(Decimal::from_literal("-0.5")), b"\x04-0.5"),
        (
            TYPE_TIDB_VECTOR_FLOAT32,
            Datum::new_vector_float32(VectorFloat32::parse("[1,2]").unwrap()),
            b"\x05[1,2]",
        ),
    ];
    for (type_code, value, body) in cases {
        let row = binary_row(&[type_code], &[value]);
        assert_eq!(row[..2], [0, 0], "the header and the NULL bitmap");
        assert_eq!(&row[2..], body, "type {type_code}");
    }
}

/// Rows of BIGINT columns only are written the same way by both writers.
#[test]
fn a_bigint_row_is_written_as_dump_binary_row_writes_it() {
    for columns in [1, 6, 7, 17] {
        let types = vec![TYPE_LONGLONG; columns];
        for null in [|_| false, |_| true, |index| index % 3 == 0] {
            let values: Vec<_> = (0..columns)
                .map(|index| if null(index) { Datum::Null } else { Datum::Int(i64::MIN + index as i64) })
                .collect();
            let mut row = Vec::new();
            dump_binary_bigint_row(&mut row, chunk_of(&types, &values).get_row(0));
            assert_eq!(row, binary_row(&types, &values), "{columns} columns");
        }
    }
}

/// `UpdateDataEncoding` and `EncodeData` for each kind of column: a binary
/// column keeps its bytes, JSON is read as utf8mb4.
#[test]
fn string_values_are_written_in_the_result_character_set() {
    let column = |type_code, charset| ColumnInfo {
        charset,
        ..typed_column(type_code)
    };
    let columns = [
        column(TYPE_VARCHAR, DEFAULT_COLLATION_ID),
        column(TYPE_VARCHAR, BINARY_DEFAULT_COLLATION_ID),
        column(TYPE_JSON, BINARY_DEFAULT_COLLATION_ID),
    ];
    let values = [
        Datum::new_string_datum("一"),
        Datum::new_string_datum("一"),
        Datum::Json(BinaryJSON::parse(r#""一""#).unwrap()),
    ];
    let chunk = chunk_of(&[TYPE_VARCHAR, TYPE_VARCHAR, TYPE_JSON], &values);
    let expected = b"\x02\xd2\xbb\x03\xe4\xb8\x80\x04\"\xd2\xbb\"";
    let mut row = Vec::new();
    let mut encoder = ResultEncoder::new("gbk");
    dump_text_row(&mut row, &columns, chunk.get_row(0), &mut encoder).unwrap();
    assert_eq!(row, expected);
    row.clear();
    dump_binary_row(&mut row, &columns, chunk.get_row(0), &mut encoder).unwrap();
    assert_eq!(row[2..], *expected);
}

/// Without a result character set a value is written in its column's own.
#[test]
fn an_unset_result_character_set_leaves_each_column_its_own() {
    let column = |charset| ColumnInfo {
        charset,
        ..typed_column(TYPE_VARCHAR)
    };
    // gbk_chinese_ci, ascii_bin and binary.
    let columns = [column(28), column(65), column(63), column(DEFAULT_COLLATION_ID)];
    let bytes = |bytes: &[u8]| Datum::Bytes(bytes.to_vec());
    let values = [bytes("雪".as_bytes()), bytes("é".as_bytes()), bytes(b"\xff"), Datum::Null];
    let chunk = chunk_of(&[TYPE_VARCHAR; 4], &values);
    let mut row = Vec::new();
    dump_text_row(&mut row, &columns, chunk.get_row(0), &mut ResultEncoder::null()).unwrap();
    assert_eq!(row, b"\x02\xd1\xa9\x01?\x01\xff\xfb");
}

/// The column of `SELECT NULL` has a type of its own.
#[test]
fn a_null_typed_column_is_one_bit_of_a_binary_row() {
    let fields = [FieldType::new(FieldTypeCode::Null)];
    let mut chunk = Chunk::new(&fields, 1, 1);
    chunk.append_null(0);
    let mut row = Vec::new();
    let columns = [typed_column(TYPE_NULL)];
    dump_binary_row(&mut row, &columns, chunk.get_row(0), &mut ResultEncoder::null()).unwrap();
    assert_eq!(row, [0x00, 0x04]);
}

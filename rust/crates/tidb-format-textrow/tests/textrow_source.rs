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
    MysqlSet, Time, TimeType,
};
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_format_textrow::{
    append_format_float, format_value_text, InvalidTypeError, TextColumn, NOT_FIXED_DECIMAL,
};
use tidb_mysql::{TypeBlob, TypeEnum, TypeJSON, TypeSet, TypeVarchar};
use tidb_mysql::types::{
    TypeDatetime, TypeDouble, TypeDuration, TypeFloat, TypeGeometry, TypeLong, TypeLonglong,
    TypeNewDecimal, TypeYear, UnsignedFlag,
};

/// Go `textrow.ColumnInfo{Type: type_code}`.
const fn column(type_code: u8) -> TextColumn {
    TextColumn {
        table_is_empty: true,
        charset: 0,
        flag: 0,
        decimal: 0,
        type_code,
    }
}

fn format(
    column: TextColumn,
    encoder: &mut ResultEncoder,
    value: &Datum,
) -> Result<Vec<u8>, InvalidTypeError> {
    let field_type = FieldType::new(FieldTypeCode::from_mysql_type(column.type_code));
    let mut chunk = Chunk::new(&[field_type], 1, 1);
    chunk.append_datum(0, value);
    // The value is appended to what the packet already holds.
    let mut buffer = b"-0.".to_vec();
    format_value_text(&mut buffer, &chunk.column(0), 0, column, encoder)?;
    assert_eq!(&buffer[..3], b"-0.");
    Ok(buffer.split_off(3))
}

/// Go `TestFormatValueText`.
#[test]
fn test_format_value_text() {
    let mut utf8 = ResultEncoder::new("utf8mb4");
    let decimal = |type_code, decimal| TextColumn { decimal, ..column(type_code) };
    let unsigned = TextColumn { flag: UnsignedFlag as u16, ..column(TypeLonglong) };
    let time = Time::new(
        CoreTime::from_date(2017, 1, 6, 0, 0, 0, 0),
        TimeType::DateTime,
        0,
    )
    .unwrap();
    let duration =
        MySqlDuration::from_nanoseconds((11 * 3600 + 30 * 60 + 45) * 1_000_000_000, 0).unwrap();
    let table = TextColumn { table_is_empty: false, ..decimal(TypeDouble, 2) };
    let cases = [
        (decimal(TypeLonglong, NOT_FIXED_DECIMAL), Datum::Int(10), "10"),
        (unsigned, Datum::UInt(11), "11"),
        // Go reads an UNSIGNED BIGINT cell with `GetUint64` whatever its
        // producer appended: SPLIT TABLE's `TOTAL_SPLIT_REGION` is an int64.
        (unsigned, Datum::Int(4), "4"),
        (unsigned, Datum::Int(-1), "18446744073709551615"),
        (column(TypeLong), Datum::Int(-10), "-10"),
        (decimal(TypeFloat, 1), Datum::Float32(1.2), "1.2"),
        (decimal(TypeFloat, 2), Datum::Float32(1.2), "1.20"),
        (decimal(TypeDouble, 1), Datum::Real(2.2), "2.2"),
        (decimal(TypeDouble, 2), Datum::Real(2.2), "2.20"),
        // A table's column keeps its full precision.
        (table, Datum::Real(2.2), "2.2"),
        (column(TypeBlob), Datum::Bytes(b"foo".to_vec()), "foo"),
        (column(TypeVarchar), Datum::new_string_datum("bar"), "bar"),
        (column(TypeDatetime), Datum::Time(time), "2017-01-06 00:00:00"),
        (column(TypeDuration), Datum::Duration(duration), "11:30:45"),
        (column(TypeNewDecimal), Datum::Decimal(Decimal::from_literal("1.23")), "1.23"),
        (column(TypeNewDecimal), Datum::Decimal(Decimal::from_literal("-1.2300")), "-1.2300"),
        (column(TypeYear), Datum::Int(0), "0000"),
        (column(TypeYear), Datum::Int(1984), "1984"),
        (column(TypeEnum), Datum::new_enum(MysqlEnum::new("ename", 0), Collation::DEFAULT), "ename"),
        (column(TypeSet), Datum::new_set(MysqlSet::new("sname", 0), Collation::DEFAULT), "sname"),
        (
            column(TypeJSON),
            Datum::Json(BinaryJSON::parse(r#"{"a": 1, "b": 2}"#).unwrap()),
            r#"{"a": 1, "b": 2}"#,
        ),
    ];
    for (column, value, expected) in cases {
        let text = format(column, &mut utf8, &value).unwrap();
        assert_eq!(String::from_utf8(text).unwrap(), expected, "{column:?} {value:?}");
    }
    let bytes = Datum::Bytes(vec![0xff, 0]);
    assert_eq!(format(column(TypeVarchar), &mut utf8, &bytes).unwrap(), [0xff, 0]);

    let mut gbk = ResultEncoder::new("gbk");
    let text = Datum::new_string_datum("一");
    assert_eq!(format(column(TypeVarchar), &mut gbk, &text).unwrap(), [0xd2, 0xbb]);
}

/// Go `TestFormatValueTextInvalidType`.
#[test]
fn test_format_value_text_invalid_type() {
    let value = Datum::Bytes(vec![1]);
    let error = format(column(TypeGeometry), &mut ResultEncoder::new("utf8mb4"), &value).unwrap_err();
    assert_eq!(error.to_string(), "invalid column type for text serialization");
}

/// Go `TestResultEncoder`.
#[test]
fn test_result_encoder() {
    // An unknown name encodes as binary and is advertised as character set 0.
    let encoder = ResultEncoder::new("utf-8");
    assert_eq!(encoder.encode_meta(b"test_string").as_ref(), b"test_string");
    assert_eq!(encoder.column_charset_id(47, true), 0);
    assert_eq!(
        ResultEncoder::new("gbk").encode_meta("一".as_bytes()).as_ref(),
        [0xd2, 0xbb]
    );
    assert_eq!(
        ResultEncoder::new("binary").encode_meta("一".as_bytes()).as_ref(),
        "一".as_bytes()
    );
}

#[test]
fn test_append_format_float() {
    // Exact vectors from pkg/format/textrow/textrow_test.go::TestAppendFormatFloat.
    let cases = [
        (99999999999999999999.0, "1e20", -1, 64),
        (1e15, "1e15", -1, 64),
        (9e14, "900000000000000", -1, 64),
        (-9999999999999999.0, "-1e16", -1, 64),
        (999999999999999.0, "999999999999999", -1, 64),
        (0.000000000000001, "0.000000000000001", -1, 64),
        (0.0000000000000009, "9e-16", -1, 64),
        (-0.0000000000000009, "-9e-16", -1, 64),
        (0.11111, "0.111", 3, 64),
        (0.111_111_111_111_111_1, "0.11111111", -1, 32),
        (0.111_111_111_111_111_1, "0.1111111111111111", -1, 64),
        (0.0000000000000009, "9e-16", 3, 64),
        (0.0, "0", -1, 64),
        (
            -340282346638528860000000000000000000000.0,
            "-3.40282e38",
            -1,
            32,
        ),
        (-34028236.0, "-34028236.00", 2, 32),
        (-17976921.34, "-17976921.34", 2, 64),
        (-3.402823466e38, "-3.40282e38", -1, 32),
        (-1.7976931348623157e308, "-1.7976931348623157e308", -1, 64),
        (10.0e20, "1e21", -1, 32),
        (1e20, "1e20", -1, 32),
        (10.0, "10", -1, 32),
        (999999986991104.0, "1e15", -1, 32),
        (1e15, "1e15", -1, 32),
        (f64::INFINITY, "0", -1, 64),
        (f64::NEG_INFINITY, "0", -1, 64),
        (1e14, "100000000000000", -1, 64),
        (1e308, "1e308", -1, 64),
        (1.2345e120, "1.235e120", 3, 64),
    ];

    for (value, expected, precision, bit_size) in cases {
        let mut got = Vec::new();
        append_format_float(&mut got, value, precision, bit_size);
        assert_eq!(
            got,
            expected.as_bytes(),
            "value={value} precision={precision} bit_size={bit_size}"
        );
    }

    let mut prefixed = b"-0.00e+04:".to_vec();
    append_format_float(&mut prefixed, 1e20, 5, 64);
    assert_eq!(prefixed, b"-0.00e+04:1e20");
}

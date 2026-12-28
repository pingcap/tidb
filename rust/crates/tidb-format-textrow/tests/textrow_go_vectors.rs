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

//! Go-generated text-protocol vectors.
//!
//! This is the tier that actually serves clients: every value a `SELECT`
//! returns over the text protocol passes through `FormatValueText`, so a
//! divergence here is a wrong answer on the wire, not an internal
//! representation detail. Each row is what `pkg/format/textrow`'s own
//! formatter emitted for the same column shape and the same value, driven
//! through a real `chunk.Row` -- never derived from this crate's output.
//!
//! Fixture: `generate_textrow_vectors.go` beside the `.tsv`. Its columns are
//! type code, flag, decimal, `Table == ""`, the input, then `OK <hex>` or
//! `ERR`.
//!
//! The `ERR` rows matter as much as the `OK` ones: Go's formatter has a
//! `default: return nil, ErrInvalidType` arm, and this crate must refuse
//! exactly the same shapes rather than inventing a rendering for them.

#![allow(non_upper_case_globals)] // Go's names of the MySQL constants

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{
    parse_duration, BinaryJSON, CoreTime, Datum, Decimal, FieldType, FieldTypeCode, MySqlDuration,
    MysqlEnum, MysqlSet, Time, TimeType,
};
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_format_textrow::{format_value_text, TextColumn};
use tidb_mysql::types::{TypeDate, TypeTimestamp};

const FIXTURE: &str =
    include_str!("../../../difftests/transaction-tests/fixtures/textrow_vectors.tsv");

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex pair"))
        .collect()
}

/// The fields of a rendered time, in order.
fn time_of(text: &str, type_code: u8, fsp: u8) -> Time {
    let mut fields = text
        .split(['-', ' ', ':', '.'])
        .map(|field| field.parse::<u32>().expect("a time field"));
    let mut next = || fields.next().unwrap_or(0);
    let core = CoreTime::from_date(
        next() as u16,
        next() as u8,
        next() as u8,
        next() as u8,
        next() as u8,
        next() as u8,
        next(),
    );
    let kind = match type_code {
        TypeDate => TimeType::Date,
        TypeTimestamp => TimeType::Timestamp,
        _ => TimeType::DateTime,
    };
    Time::new(core, kind, i64::from(fsp)).expect("time")
}

#[test]
fn format_value_text_go_vectors() {
    let mut rows = 0_usize;
    for line in FIXTURE.lines().filter(|line| !line.trim().is_empty()) {
        let fields: Vec<&str> = line.split('\t').collect();
        assert!(fields.len() >= 6, "malformed fixture line: {line}");
        let type_code: u8 = fields[0].parse().expect("type code");
        let decimal: u8 = fields[2].parse().expect("decimal");
        let column = TextColumn {
            table_is_empty: fields[3] == "1",
            charset: 46,
            flag: fields[1].parse().expect("flag"),
            decimal,
            type_code,
        };
        let input = fields[4];

        // The input encoding keeps floats as their exact BIT PATTERN, so no
        // decimal round trip stands between Go's value and this one.
        let (tag, payload) = input.split_once(':').expect("tagged input");
        let bits = |text| u64::from_str_radix(text, 16).expect("float bits");
        let value = match tag {
            "i" => Datum::Int(payload.parse().expect("i64")),
            "u" => Datum::UInt(payload.parse().expect("u64")),
            "f64" => Datum::Real(f64::from_bits(bits(payload))),
            "f32" => Datum::Float32(f64::from(f32::from_bits(bits(payload) as u32))),
            "d" => Datum::Decimal(Decimal::from_literal(payload)),
            "b" => Datum::Bytes(unhex(payload)),
            "t" => Datum::Time(time_of(payload, type_code, decimal)),
            "dur" => {
                let parsed = parse_duration(payload.as_bytes(), i64::from(decimal)).expect("duration");
                Datum::Duration(
                    MySqlDuration::from_nanoseconds(parsed.nanoseconds(), i64::from(decimal))
                        .expect("duration"),
                )
            }
            "enum" => Datum::new_enum(MysqlEnum::new(payload, 1), tidb_charset::Collation::DEFAULT),
            "set" => Datum::new_set(MysqlSet::new(payload, 1), tidb_charset::Collation::DEFAULT),
            "json" => Datum::Json(BinaryJSON::parse(r#"{"k": [1, "x", null]}"#).expect("JSON")),
            other => panic!("unknown input tag {other}"),
        };
        let field_type = FieldType::new(FieldTypeCode::from_mysql_type(type_code));
        let mut chunk = Chunk::new(&[field_type], 1, 1);
        chunk.append_datum(0, &value);

        let mut text = Vec::new();
        let got = format_value_text(
            &mut text,
            &chunk.column(0),
            0,
            column,
            &mut ResultEncoder::new("utf8mb4"),
        );
        let label = format!("{column:?} input={input}");
        match fields[5] {
            "OK" => {
                got.unwrap_or_else(|error| panic!("{label}: Go formatted it, we errored {error}"));
                assert_eq!(hex(&text), fields[6], "{label}");
            }
            "ERR" => assert!(got.is_err(), "{label}: Go refused this shape, we did not"),
            other => panic!("unknown status {other}"),
        }
        rows += 1;
    }
    assert_eq!(rows, 1516, "fixture row count");
}

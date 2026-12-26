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

use tidb_server::prepared_statement::decode_prepared_statement_close;
use tidb_server::prepared_statement::decode_prepared_statement_execute;
use tidb_server::prepared_statement::decode_prepared_statement_execute_with_bound_params;
use tidb_server::prepared_statement::decode_prepared_statement_fetch;
use tidb_server::prepared_statement::decode_prepared_statement_send_long_data;
use tidb_server::prepared_statement::encode_prepared_statement_prepare_response;
use tidb_server::prepared_statement::split_prepared_statement_execute;
use tidb_server_internal_column::ColumnInfo;
use tidb_server::prepared_statement::PreparedParameterType;
use tidb_server::prepared_statement::PreparedParameterTypes;
use tidb_server::prepared_statement::PreparedStatementError;
use tidb_server::prepared_statement::PreparedStatementSendLongData;
use tidb_param::PreparedValue;
use tidb_server::resultset::ResultSetOptions;
use tidb_format_textrow::TYPE_LONGLONG;

/// pkg/server/internal/parse/parse.go:35-48 `StmtFetchCmd`.
///
/// The wire field is a u32, but TiDB caps every valid request at 1024 rows.
/// Pin both sides of the boundary and the largest encodable request so this
/// test observes the cap rather than one recorded packet.
#[test]
fn stmt_fetch_matches_every_go_source_row() {
    let cases = [
        (vec![3, 0, 0, 0, 50, 0, 0, 0], Some((3, 50))),
        (vec![5, 0, 0, 0, 232, 3, 0, 0], Some((5, 1000))),
        (vec![5, 0, 0, 0, 0, 8, 0, 0], Some((5, 1024))),
        (vec![5, 0, 0], None),
        (vec![1, 0, 0, 0, 3, 2, 0, 0, 3, 5, 6], None),
        (vec![], None),
    ];

    for (payload, expected) in cases {
        match expected {
            Some(expected) => assert_eq!(decode_prepared_statement_fetch(&payload), Ok(expected)),
            None => assert!(decode_prepared_statement_fetch(&payload).is_err()),
        }
    }
}

#[test]
fn stmt_fetch_caps_the_requested_row_count_at_the_go_boundary() {
    for (requested, expected) in [
        (1023_u32, 1023_u32),
        (1024, 1024),
        (1025, 1024),
        (u32::MAX, 1024),
    ] {
        let mut payload = 7_u32.to_le_bytes().to_vec();
        payload.extend_from_slice(&requested.to_le_bytes());
        assert_eq!(
            decode_prepared_statement_fetch(&payload),
            Ok((7, expected)),
            "requested={requested}"
        );
    }
}

#[test]
fn stmt_fetch_rejects_every_non_eight_byte_packet() {
    for length in [0_usize, 3, 7, 9, 11] {
        assert!(
            decode_prepared_statement_fetch(&vec![0; length]).is_err(),
            "length={length}"
        );
    }
    assert_eq!(
        decode_prepared_statement_fetch(&[3, 0, 0, 0, 50, 0, 0, 0]),
        Ok((3, 50))
    );
}

fn longlong_column(name: &str) -> ColumnInfo {
    ColumnInfo {
        schema: "sysbench_rs".into(),
        table: "t".into(),
        org_table: "t".into(),
        name: name.into(),
        org_name: name.into(),
        column_length: 20,
        charset: 63,
        flag: 0,
        decimal: 0,
        type_code: TYPE_LONGLONG,
        default_value: None,
    }
}

fn execute_payload(statement_id: u32, new_types: bool, value: i64) -> Vec<u8> {
    let mut packet = Vec::new();
    packet.extend_from_slice(&statement_id.to_le_bytes());
    packet.push(0); // no cursor
    packet.extend_from_slice(&1_u32.to_le_bytes());
    packet.push(0); // one non-NULL parameter
    packet.push(u8::from(new_types));
    if new_types {
        packet.extend_from_slice(&[0x08, 0]); // signed MYSQL_TYPE_LONGLONG
    }
    packet.extend_from_slice(&value.to_le_bytes());
    packet
}

// One-parameter execute packet carrying an explicit type pair and raw value
// bytes, so a test can drive any admitted integer width.
fn execute_payload_typed(
    statement_id: u32,
    type_code: u8,
    flag: u8,
    value_bytes: &[u8],
) -> Vec<u8> {
    let mut packet = Vec::new();
    packet.extend_from_slice(&statement_id.to_le_bytes());
    packet.push(0); // no cursor
    packet.extend_from_slice(&1_u32.to_le_bytes());
    packet.push(0); // one non-NULL parameter
    packet.push(1); // new parameter types follow
    packet.push(type_code);
    packet.push(flag);
    packet.extend_from_slice(value_bytes);
    packet
}

#[test]
fn execute_decodes_each_signed_integer_width_with_sign_extension() {
    // Go ExecBinaryParam widens int8/int16/int32/int64 to one int64 datum;
    // TypeTiny=1, Short/Year=2, Int24/Long=4, Longlong=8 wire bytes.
    let cases: &[(u8, &[u8], i64)] = &[
        (0x01, &[0xff], -1),                               // TypeTiny
        (0x01, &[0x7f], 127),                              // TypeTiny max
        (0x02, &[0x00, 0x80], -32768),                     // TypeShort min
        (0x0d, &[0xff, 0x7f], 32767),                      // TypeYear (2 bytes)
        (0x03, &[0xff, 0xff, 0xff, 0xff], -1),             // TypeLong
        (0x09, &[0x78, 0x56, 0x34, 0x12], 0x1234_5678),    // TypeInt24 (4 wire bytes)
        (0x08, &[0x00, 0, 0, 0, 0, 0, 0, 0x80], i64::MIN), // TypeLonglong
    ];
    for (type_code, value_bytes, expected) in cases {
        let decoded = decode_prepared_statement_execute(
            &execute_payload_typed(7, *type_code, 0, value_bytes),
            1,
            None,
        )
        .unwrap();
        assert_eq!(
            decoded.values,
            vec![PreparedValue::SignedLongLong(*expected)],
            "type {type_code:#x}"
        );
    }
    // The remembered type vector names the concrete width for later reuse.
    let tiny =
        decode_prepared_statement_execute(&execute_payload_typed(7, 0x01, 0, &[0x01]), 1, None)
            .unwrap();
    assert_eq!(
        tiny.parameter_types,
        PreparedParameterTypes::New(vec![PreparedParameterType::new(0x01, false)])
    );
}

#[test]
fn execute_decodes_a_string_parameter() {
    // TYPE_VARCHAR (0x0f) carries a length-encoded string; utf8 identity for this
    // node, so the raw bytes pass through (ExecBinaryParam's string arm).
    let decoded = decode_prepared_statement_execute(
        &execute_payload_typed(7, 0x0f, 0, &[0x03, b'a', b'b', b'c']),
        1,
        None,
    )
    .unwrap();
    assert_eq!(decoded.values, vec![PreparedValue::String(b"abc".to_vec())]);
    assert_eq!(
        decoded.parameter_types,
        PreparedParameterTypes::New(vec![PreparedParameterType::new(0x0f, false)])
    );
}

/// The other half of Go `TestParseExecArgsAndEncode`
/// (`pkg/server/conn_stmt_params_test.go:319`), on the decoder the SERVER
/// actually runs.
///
/// The connection charset reaches the package splitter before typed
/// interpretation, so GBK bytes become UTF-8 at the same boundary as Go.
#[test]
fn execute_decodes_a_gbk_string_parameter_to_utf8() {
    let packet = execute_payload_typed(7, 0x0f, 0, &[0x04, 0xb2, 0xe2, 0xca, 0xd4]);
    let decoded = split_prepared_statement_execute(&packet, 1, None)
        .unwrap()
        .decode(&[], "gbk")
        .unwrap();
    assert_eq!(
        decoded.values,
        vec![PreparedValue::String("测试".as_bytes().to_vec())]
    );
}

#[test]
fn execute_decodes_one_signed_bigint_and_retains_type_reuse_representation() {
    let first = decode_prepared_statement_execute(&execute_payload(7, true, -42), 1, None).unwrap();
    assert_eq!(first.statement_id, 7);
    assert_eq!(first.cursor_flags, 0);
    assert_eq!(
        first.parameter_types,
        PreparedParameterTypes::New(vec![PreparedParameterType::new(TYPE_LONGLONG, false)])
    );
    assert_eq!(first.values, vec![PreparedValue::SignedLongLong(-42)]);

    let second = decode_prepared_statement_execute(
        &execute_payload(7, false, i64::MAX),
        1,
        Some(&[PreparedParameterType::new(TYPE_LONGLONG, false)]),
    )
    .unwrap();
    assert_eq!(second.parameter_types, PreparedParameterTypes::Reuse);
    assert_eq!(second.values, vec![PreparedValue::SignedLongLong(i64::MAX)]);
}

#[test]
fn execute_rejects_malformed_headers_cursor_modes_and_values() {
    // Go `handleStmtExecute`'s `len(data) < 9` gate fires before any field
    // is read, so a short header is the plain `mysql.ErrMalformPacket`.
    assert_eq!(
        decode_prepared_statement_execute(&[1, 0, 0], 1, None),
        Err(PreparedStatementError::MalformPacket)
    );
    assert_eq!(
        decode_prepared_statement_execute(&execute_payload(0, true, 1), 1, None),
        Err(PreparedStatementError::ZeroStatementId)
    );
    for flag in [2, 4, 6] {
        let mut packet = execute_payload(1, true, 1);
        packet[4] = flag;
        assert_eq!(
            decode_prepared_statement_execute(&packet, 1, None),
            Err(PreparedStatementError::UnsupportedCursorFlag(flag))
        );
        assert_eq!(
            PreparedStatementError::UnsupportedCursorFlag(flag).to_string(),
            if flag & 2 != 0 { "unsupported flag: CursorTypeForUpdate" } else { "unsupported flag: CursorTypeScrollable" }
        );
    }
    // Go `parseBinaryParams`: types no execute has sent are malformed only
    // for a parameter that needs its type, which a NULL does not.
    let mut reuse = execute_payload(1, false, 1);
    assert_eq!(
        decode_prepared_statement_execute(&reuse, 1, None),
        Err(PreparedStatementError::BinaryParameter(
            tidb_server::binary_params::BinaryParamError::MalformedPacket
        ))
    );
    reuse[9] = 1;
    assert_eq!(
        decode_prepared_statement_execute(&reuse, 1, None).unwrap().values,
        vec![PreparedValue::Null]
    );
    // A packet that ends in its NULL bitmap, its new-types flag or its type
    // vector is Go's `mysql.ErrMalformPacket`.
    for length in [9, 10, 11, 12] {
        assert_eq!(
            decode_prepared_statement_execute(&execute_payload(1, true, 1)[..length], 1, None),
            Err(PreparedStatementError::MalformPacket),
            "{length} bytes"
        );
    }
    // Go `expression.ExecBinaryParam`: a temporal value of a length or sign
    // it does not know is malformed too.
    for (type_code, value) in [(0x0c, &[1_u8, 9][..]), (0x0b, &[1, 9]), (0x0b, &[8, 2, 0, 0, 0, 0, 0, 0, 0])] {
        assert_eq!(
            decode_prepared_statement_execute(&execute_payload_typed(1, type_code, 0, value), 1, None)
                .unwrap_err()
                .to_string(),
            "malform packet error"
        );
    }
    assert_eq!(
        decode_prepared_statement_execute(&execute_payload(1, true, 1)[..15], 1, None),
        Err(PreparedStatementError::BinaryParameter(
            tidb_server::binary_params::BinaryParamError::MalformedPacket
        ))
    );
    let unknown = execute_payload_typed(1, 0x9f, 0, &[]);
    assert_eq!(
        decode_prepared_statement_execute(&unknown, 1, None),
        Err(PreparedStatementError::BinaryParameter(
            tidb_server::binary_params::BinaryParamError::UnknownFieldType { type_code: 0x9f }
        ))
    );
}

#[test]
fn execute_ignores_fields_and_suffixes_that_go_does_not_observe() {
    let mut packet = execute_payload(1, true, 7);
    packet[4] = 0x80; // unknown cursor bits are ignored
    packet[5..9].copy_from_slice(&9_u32.to_le_bytes()); // iteration count is skipped
    packet[9] = 0xfe; // padding bits outside parameter zero are ignored
    packet[12] = 0x40; // only the unsigned flag bit is observed
    packet.extend_from_slice(b"unused suffix");
    let decoded = decode_prepared_statement_execute(&packet, 1, None).unwrap();
    assert_eq!(decoded.values, vec![PreparedValue::SignedLongLong(7)]);

    // Go treats only an exact value of 1 as "new types follow"; every other
    // value reuses the remembered vector.
    let mut noncanonical_reuse = execute_payload(1, false, 8);
    noncanonical_reuse[10] = 2;
    let decoded = decode_prepared_statement_execute(
        &noncanonical_reuse,
        1,
        Some(&[PreparedParameterType::new(TYPE_LONGLONG, false)]),
    )
    .unwrap();
    assert_eq!(decoded.parameter_types, PreparedParameterTypes::Reuse);
    assert_eq!(decoded.values, vec![PreparedValue::SignedLongLong(8)]);

    // Go does not parse execute value bytes at all for a zero-marker statement.
    assert!(decode_prepared_statement_execute(&execute_payload(1, true, 1), 0, None).is_ok());

    // A bitmap NULL consumes no value bytes; any suffix remains unobserved.
    let mut null_with_suffix = execute_payload(1, true, 1);
    null_with_suffix[9] = 1;
    assert_eq!(
        decode_prepared_statement_execute(&null_with_suffix, 1, None)
            .unwrap()
            .values,
        vec![PreparedValue::Null]
    );

    // TYPE_GEOMETRY belongs to Go's string-like family.
    let geometry = execute_payload_typed(1, 0xff, 0, &[3, b'g', b'e', b'o']);
    assert_eq!(
        decode_prepared_statement_execute(&geometry, 1, None)
            .unwrap()
            .values,
        vec![PreparedValue::String(b"geo".to_vec())]
    );

    // The BLOB family is Go's `NewBytesDatum` arm, apart from the string
    // family's `NewDatum(string)`: TYPE_BLOB (0xfc) and TYPE_TINY_BLOB
    // (0xf9) decode to bytes, TYPE_STRING (0xfe) to a string.
    for (type_code, expected) in [
        (0xfc, PreparedValue::Bytes(b"raw".to_vec())),
        (0xf9, PreparedValue::Bytes(b"raw".to_vec())),
        (0xfe, PreparedValue::String(b"raw".to_vec())),
    ] {
        assert_eq!(
            decode_prepared_statement_execute(
                &execute_payload_typed(1, type_code, 0, &[3, b'r', b'a', b'w']),
                1,
                None,
            )
            .unwrap()
            .values,
            vec![expected]
        );
    }

    // A length-encoded NULL has family-specific Go datum semantics: blob nil
    // reads as empty bytes, while string and decimal nil are SQL NULL here.
    for (type_code, expected) in [
        (0xfc, PreparedValue::Bytes(Vec::new())),
        (0x0f, PreparedValue::Null),
        (0xf6, PreparedValue::Null),
    ] {
        assert_eq!(
            decode_prepared_statement_execute(
                &execute_payload_typed(1, type_code, 0, &[0xfb]),
                1,
                None,
            )
            .unwrap()
            .values,
            vec![expected]
        );
    }
}

#[test]
fn prepare_metadata_and_silent_close_match_mysql_packet_contract() {
    let packets = encode_prepared_statement_prepare_response(
        7,
        &[longlong_column("id")],
        &[longlong_column("value")],
        ResultSetOptions {
            status_flags: 2,
            ..ResultSetOptions::default()
        },
    )
    .unwrap();
    assert_eq!(packets.len(), 5);
    assert_eq!(packets[0], vec![0, 7, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0]);
    assert_eq!(packets[1][0], 0x03); // length-encoded catalog "def"
    assert_eq!(packets[2], vec![0xfe, 0, 0, 2, 0]);
    assert_eq!(packets[3][0], 0x03);
    assert_eq!(packets[4], packets[2]);
    assert_eq!(decode_prepared_statement_close(&7_u32.to_le_bytes()), Ok(7));
    assert_eq!(
        decode_prepared_statement_close(&[7, 0, 0]),
        Err(PreparedStatementError::Truncated {
            field: "statement ID",
            required: 4,
            available: 3,
        })
    );
    assert_eq!(decode_prepared_statement_close(&[7, 0, 0, 0, 1]), Ok(7));
}

/// Go `ExecBinaryParam` builds one datum per parameter family. Each family
/// this leaf decodes is driven here from a real execute packet.
#[test]
fn execute_decodes_every_parameter_family() {
    // A NULL parameter is a bitmap bit and no value bytes at all.
    let mut null_packet = Vec::new();
    null_packet.extend_from_slice(&1_u32.to_le_bytes());
    null_packet.push(0);
    null_packet.extend_from_slice(&1_u32.to_le_bytes());
    null_packet.push(1); // the one parameter is NULL
    null_packet.push(1); // new types follow
    null_packet.extend_from_slice(&[0x08, 0]);
    assert_eq!(
        decode_prepared_statement_execute(&null_packet, 1, None)
            .expect("a NULL parameter decodes")
            .values,
        vec![PreparedValue::Null]
    );

    // Every other family carries its own value bytes.
    let cases: Vec<(&str, u8, u8, Vec<u8>, PreparedValue)> = vec![
        (
            "unsigned tiny",
            0x01,
            0x80,
            vec![0xff],
            PreparedValue::UnsignedLongLong(255),
        ),
        (
            "signed tiny",
            0x01,
            0,
            vec![0xff],
            PreparedValue::SignedLongLong(-1),
        ),
        (
            "unsigned bigint",
            0x08,
            0x80,
            u64::MAX.to_le_bytes().to_vec(),
            PreparedValue::UnsignedLongLong(u64::MAX),
        ),
        (
            "float",
            0x04,
            0,
            1.5_f32.to_bits().to_le_bytes().to_vec(),
            PreparedValue::Float(1.5),
        ),
        (
            "double",
            0x05,
            0,
            2.5_f64.to_bits().to_le_bytes().to_vec(),
            PreparedValue::Double(2.5),
        ),
        (
            "decimal",
            0xf6,
            0,
            {
                let digits = b"12.345";
                let mut encoded = vec![digits.len() as u8];
                encoded.extend_from_slice(digits);
                encoded
            },
            PreparedValue::Decimal(b"12.345".to_vec()),
        ),
    ];
    // The temporal families, whose payload length picks how much of the
    // value it carries -- Go's binaryDate/binaryDateTime/binaryTimestamp and
    // binaryDuration produce exactly these renderings.
    let temporal_cases: Vec<(&str, u8, Vec<u8>, &str)> = vec![
        ("zero datetime", 0x0c, vec![0], "0000-00-00 00:00:00"),
        (
            "date only",
            0x0a,
            {
                let mut payload = vec![4];
                payload.extend_from_slice(&2020_u16.to_le_bytes());
                payload.push(3);
                payload.push(5);
                payload
            },
            "2020-03-05",
        ),
        (
            "datetime",
            0x0c,
            {
                let mut payload = vec![7];
                payload.extend_from_slice(&2020_u16.to_le_bytes());
                payload.extend_from_slice(&[3, 5, 6, 7, 8]);
                payload
            },
            "2020-03-05 06:07:08",
        ),
        (
            "timestamp with microseconds",
            0x07,
            {
                let mut payload = vec![11];
                payload.extend_from_slice(&2020_u16.to_le_bytes());
                payload.extend_from_slice(&[3, 5, 6, 7, 8]);
                payload.extend_from_slice(&123_456_u32.to_le_bytes());
                payload
            },
            "2020-03-05 06:07:08.123456",
        ),
        (
            "negative duration",
            0x0b,
            {
                let mut payload = vec![8, 1];
                payload.extend_from_slice(&2_u32.to_le_bytes());
                payload.extend_from_slice(&[3, 4, 5]);
                payload
            },
            "-2 03:04:05",
        ),
        (
            "duration with microseconds",
            0x0b,
            {
                let mut payload = vec![12, 0];
                payload.extend_from_slice(&1_u32.to_le_bytes());
                payload.extend_from_slice(&[2, 3, 4]);
                payload.extend_from_slice(&500_000_u32.to_le_bytes());
                payload
            },
            "1 02:03:04.500000",
        ),
    ];
    for (name, type_code, payload, expected) in temporal_cases {
        let packet = execute_payload_typed(1, type_code, 0, &payload);
        assert_eq!(
            decode_prepared_statement_execute(&packet, 1, None)
                .unwrap_or_else(|error| panic!("{name} should decode: {error:?}"))
                .values,
            vec![match type_code {
                0x0a => PreparedValue::Date(expected.to_owned()),
                0x0b => PreparedValue::Duration {
                    text: expected.to_owned(),
                    fsp: if payload[0] == 12 { 6 } else { 0 },
                },
                _ => PreparedValue::Datetime(expected.to_owned()),
            }],
            "{name}"
        );
    }

    for (name, type_code, flag, value_bytes, expected) in cases {
        let packet = execute_payload_typed(1, type_code, flag, &value_bytes);
        assert_eq!(
            decode_prepared_statement_execute(&packet, 1, None)
                .unwrap_or_else(|error| panic!("{name} should decode: {error:?}"))
                .values,
            vec![expected],
            "{name}"
        );
    }
}

/// pkg/server/conn_stmt.go:610-625 handleStmtSendLongData.
///
/// Four bytes of statement ID, two of parameter ID, and the rest is the
/// chunk verbatim -- no length prefix, no terminator. Fewer than six bytes is
/// Go's `mysql.ErrMalformPacket`.
#[test]
fn send_long_data_splits_into_statement_parameter_and_chunk() {
    let mut payload = Vec::new();
    payload.extend_from_slice(&9_u32.to_le_bytes());
    payload.extend_from_slice(&2_u16.to_le_bytes());
    payload.extend_from_slice(b"chunk\0with a NUL");
    assert_eq!(
        decode_prepared_statement_send_long_data(&payload),
        Ok(PreparedStatementSendLongData {
            statement_id: 9,
            parameter_id: 2,
            chunk: b"chunk\0with a NUL".to_vec(),
        })
    );

    // An empty chunk is legal: Go stores an empty buffer for it, which is
    // how "bound to nothing" stays distinct from "never bound".
    assert_eq!(
        decode_prepared_statement_send_long_data(&payload[..6]),
        Ok(PreparedStatementSendLongData {
            statement_id: 9,
            parameter_id: 2,
            chunk: Vec::new(),
        })
    );

    assert!(matches!(
        decode_prepared_statement_send_long_data(&payload[..5]),
        Err(PreparedStatementError::Truncated { required: 6, .. })
    ));
}

/// pkg/server/conn_stmt_params.go:48-71: a bound parameter takes its value
/// from the long-data buffer and consumes NOTHING from the value section, so
/// the parameters after it still decode at the right offsets.
#[test]
fn a_bound_parameter_consumes_no_bytes_from_the_execute_value_section() {
    let mut payload = Vec::new();
    payload.extend_from_slice(&3_u32.to_le_bytes());
    payload.push(0);
    payload.extend_from_slice(&1_u32.to_le_bytes());
    payload.push(0); // null bitmap
    payload.push(1); // new types bound
    payload.extend_from_slice(&[0xfc, 0, 0x08, 0]); // BLOB, then LONGLONG
    payload.extend_from_slice(&77_i64.to_le_bytes());

    let decoded = decode_prepared_statement_execute_with_bound_params(
        &payload,
        2,
        None,
        &[Some(b"long data".to_vec()), None],
    )
    .unwrap();
    assert_eq!(
        decoded.values,
        vec![
            PreparedValue::Bytes(b"long data".to_vec()),
            PreparedValue::SignedLongLong(77),
        ]
    );

    // The NULL bitmap loses to the buffer: MariaDB sets the bit even for a
    // parameter it sent as long data (Go's own comment,
    // pkg/server/conn_stmt_params.go:74-77).
    let mut null_marked = payload.clone();
    null_marked[9] = 0b01;
    let decoded = decode_prepared_statement_execute_with_bound_params(
        &null_marked,
        2,
        None,
        &[Some(b"long data".to_vec()), None],
    )
    .unwrap();
    assert_eq!(
        decoded.values[0],
        PreparedValue::Bytes(b"long data".to_vec())
    );
}

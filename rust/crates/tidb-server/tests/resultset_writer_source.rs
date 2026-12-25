// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(missing_docs)]

use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};
use std::collections::VecDeque;

use tidb_datatype::{BinaryJSON, BinaryLiteral, CoreTime, Datum, Decimal, MySqlDuration, MysqlEnum, MysqlSet, Time, TimeType, VectorFloat32};
use tidb_charset::Collation;
use tidb_server::resultset::ResultSetOptions;
use tidb_server_internal_column::TYPE_BIT;
use tidb_server_internal_column::TYPE_ENUM;
use tidb_server_internal_column::TYPE_JSON;
use tidb_server_internal_column::TYPE_SET;
use tidb_server_internal_column::TYPE_TIDB_VECTOR_FLOAT32;
use tidb_server_internal_column::TYPE_VAR_STRING;
use tidb_server_internal_dump::append_length_encoded_bytes;
use tidb_format_textrow::TYPE_DATETIME;
use tidb_format_textrow::TYPE_DOUBLE;
use tidb_format_textrow::TYPE_DURATION;
use tidb_format_textrow::TYPE_FLOAT;
use tidb_format_textrow::TYPE_GEOMETRY;
use tidb_format_textrow::TYPE_LONG;
use tidb_format_textrow::TYPE_LONGLONG;
use tidb_format_textrow::TYPE_NEW_DECIMAL;
use tidb_format_textrow::TYPE_YEAR;
use tidb_format_textrow::UNSIGNED_FLAG;
use tidb_server::connection_resultset::write_connection_result_set_to_sink;
use tidb_session::domain::resultset_source::ResultSetSource;
use tidb_server::resultset_writer::{write_result_set, ResultSetSink, SinkWriteError};

#[derive(Default)]
struct Source {
    events: VecDeque<Result<Vec<Vec<Datum>>, tidb_terror::MysqlError>>,
    log: Vec<&'static str>,
    columns: Option<Vec<ResultFieldMetadata>>,
    columns_calls: usize,
    finish_error: Option<String>,
    close_calls: usize,
    field_types: Vec<tidb_datatype::FieldType>,
    live_status: bool,
}

impl Source {
    fn native(mut self) -> Self {
        self.field_types = self
            .columns
            .clone()
            .unwrap_or_else(|| vec![column()])
            .iter()
            .map(|column| {
                let mut field = tidb_datatype::FieldType::new(column.field_type.code);
                field.add_flags(u32::from(column.field_type.flags));
                field.set_decimal(column.field_type.decimal.map_or(-1, i64::from));
                field
            })
            .collect();
        self
    }
}

impl ResultSetSource for Source {
    fn statement_status(&self) -> Option<tidb_session::domain::resultset_source::StatementStatus<'_>> {
        self.live_status
            .then(|| tidb_session::domain::resultset_source::StatementStatus {
                warnings: if self.log.contains(&"finish") { 7 } else { 3 },
                status: tidb_variable::wire_status::WireStatus::AUTOCOMMIT,
                affected_rows: 0,
                last_insert_id: 0,
                info: &[],
            })
    }

    fn new_chunk(&self) -> Option<tidb_chunk::chunk::Chunk> {
        (!self.field_types.is_empty())
            .then(|| tidb_chunk::chunk::Chunk::new(&self.field_types, 8, 8))
    }
    fn field_types(&self) -> &[tidb_datatype::FieldType] {
        &self.field_types
    }
    fn next_chunk(
        &mut self,
        chunk: &mut tidb_chunk::chunk::Chunk,
    ) -> Result<(), tidb_terror::MysqlError> {
        chunk.reset();
        for row in self.next_batch(8)? {
            for (i, datum) in row.iter().enumerate() {
                chunk.append_datum(i, datum);
            }
        }
        Ok(())
    }

    fn next_batch(&mut self, _: usize) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
        self.log.push("next");
        self.events.pop_front().unwrap_or(Ok(Vec::new()))
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        self.log.push("columns");
        self.columns_calls += 1;
        Ok(self.columns.clone().unwrap_or_else(|| vec![column()]))
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.log.push("finish");
        self.finish_error
            .clone()
            .map_or(Ok(()), |error| Err(error.into()))
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.log.push("close");
        self.close_calls += 1;
        Ok(())
    }
}

#[derive(Default)]
struct Sink {
    payloads: Vec<Vec<u8>>,
    fail_at: Option<usize>,
    flushes: usize,
}

#[derive(Default)]
struct CountingSink {
    packets: usize,
    flushes: usize,
}

impl ResultSetSink for CountingSink {
    fn write_payload(&mut self, _: &[u8]) -> Result<(), SinkWriteError> {
        self.packets += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkWriteError> {
        self.flushes += 1;
        Ok(())
    }

    fn packets_written(&self) -> usize {
        self.packets
    }
}

impl ResultSetSink for Sink {
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), SinkWriteError> {
        if self.fail_at == Some(self.payloads.len()) {
            return Err(SinkWriteError {
                message: "write failed".to_owned(),
                bytes_escaped: true,
            });
        }
        self.payloads.push(payload.to_vec());
        Ok(())
    }

    fn flush(&mut self) -> Result<(), SinkWriteError> {
        self.flushes += 1;
        Ok(())
    }

    fn packets_written(&self) -> usize {
        self.payloads.len()
    }
}

fn column() -> ResultFieldMetadata {
    ResultFieldMetadata {
        schema: Default::default(),
        table: Default::default(),
        org_table: Default::default(),
        name: "a".into(),
        org_name: Default::default(),
        empty_org_name: true,
        field_type: ResultFieldTypeMetadata {
            code: tidb_datatype::FieldTypeCode::Long,
            flags: 0,
            flen: Some(11),
            decimal: Some(0),
            collation: tidb_charset::Collation::Binary,
        },
    }
}

fn typed_column(type_code: u8, decimal: u8) -> ResultFieldMetadata {
    let mut field = column();
    field.field_type.code = tidb_datatype::FieldTypeCode::from_mysql_type(type_code);
    field.field_type.decimal = Some(decimal);
    field
}

#[test]
fn first_next_error_is_retryable_and_never_reads_columns_or_writes() {
    // Go pkg/expression/builtin_math_test.go: TestCot, carried through both
    // result protocols without changing code, SQLSTATE or message.
    for (index, write) in
        [
            write_result_set::<Source, Sink>,
            tidb_server::connection_resultset::write_connection_binary_result_set_to_sink::<
                Source,
                Sink,
            >,
        ]
        .into_iter()
        .enumerate()
    {
        let expected = tidb_terror::MysqlError::from_terror(
            &tidb_datatype::types_errors::ERR_OVERFLOW
                .gen_with_stack("DOUBLE value is out of range in 'cot(0)'"),
        );
        let mut source = Source {
            events: [Err(expected.clone())].into(),
            ..Source::default()
        };
        let mut sink = Sink::default();
        let error = write(&mut source, &mut sink, ResultSetOptions::default(), 32).unwrap_err();
        assert_eq!(error.cause, expected);
        assert_eq!(error.cause.state, *b"22003");
        assert!(error.retryable);
        assert!(!error.bytes_escaped);
        assert_eq!(source.columns_calls, 0);
        assert!(sink.payloads.is_empty());
        let expected_log: &[&str] = if index == 0 {
            &["next"]
        } else {
            &["next", "finish", "close"]
        };
        assert_eq!(source.log, expected_log);
    }
}

#[test]
fn empty_first_next_still_emits_metadata_then_finishes_and_emits_eof() {
    let mut source = Source::default();
    let mut sink = Sink::default();
    let outcome =
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 32).unwrap();
    assert_eq!(source.log, ["next", "columns", "finish"]);
    assert_eq!(outcome.rows_written, 0);
    assert_eq!(sink.payloads.len(), 4);
    assert_eq!(sink.flushes, 1);
    assert_eq!(sink.payloads.first().unwrap(), &[1]);
    assert_eq!(sink.payloads.last().unwrap()[0], 0xfe);

    // Go writeChunks reads live WarningCount at metadata and after Finish.
    for binary in [false, true] {
        let mut source = Source {
            live_status: true,
            ..Source::default()
        }
        .native();
        let mut sink = Sink::default();
        let options = ResultSetOptions {
            status_flags: 8,
            ..ResultSetOptions::default()
        };
        if binary {
            tidb_server::connection_resultset::write_connection_binary_result_set_to_sink(
                &mut source,
                &mut sink,
                options,
                8,
            )
            .unwrap();
        } else {
            write_connection_result_set_to_sink(&mut source, &mut sink, options, 8).unwrap();
        }
        assert_eq!(sink.payloads[2], [0xfe, 3, 0, 10, 0]);
        assert_eq!(sink.payloads[3], [0xfe, 7, 0, 10, 0]);
    }
}

#[test]
fn connection_empty_result_finishes_closes_and_emits_terminal_eof() {
    let mut source = Source::default();
    let mut sink = Sink::default();
    let outcome = write_connection_result_set_to_sink(
        &mut source,
        &mut sink,
        ResultSetOptions::default(),
        32,
    )
    .unwrap();

    assert_eq!(source.log, ["next", "columns", "finish", "close"]);
    assert_eq!(outcome.rows_written, 0);
    assert_eq!(sink.payloads.len(), 4);
    assert_eq!(sink.flushes, 1);
    assert_eq!(sink.payloads.last().unwrap()[0], 0xfe);
}

#[test]
fn second_next_error_is_nonretryable_after_metadata_and_rows_escape() {
    let mut source = Source {
        events: [
            Ok(vec![vec![Datum::Int(7)]]),
            Err("second next failed".into()),
        ]
        .into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error =
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 1).unwrap_err();
    assert!(!error.retryable);
    assert!(error.bytes_escaped);
    assert_eq!(source.log, ["next", "columns", "next"]);
    assert!(sink
        .payloads
        .iter()
        .any(|payload| payload.as_slice() == b"\x017"));
}

#[test]
fn connection_finishes_before_close_on_early_error_without_double_finish() {
    let mut source = Source {
        events: [Err("first next failed".into())].into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error = write_connection_result_set_to_sink(
        &mut source,
        &mut sink,
        ResultSetOptions::default(),
        32,
    )
    .unwrap_err();
    assert!(error.retryable);
    assert_eq!(source.log, ["next", "finish", "close"]);
    assert_eq!(source.close_calls, 1);

    let mut source = Source {
        finish_error: Some("finish failed".to_owned()),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error = write_connection_result_set_to_sink(
        &mut source,
        &mut sink,
        ResultSetOptions::default(),
        32,
    )
    .unwrap_err();
    assert_eq!(error.cause.message, "finish failed");
    assert_eq!(source.log, ["next", "columns", "finish", "close"]);
    assert_eq!(source.close_calls, 1);
}

#[test]
fn first_pulled_row_format_error_is_nonretryable_and_connection_is_cleaned_up() {
    let mut source = Source {
        events: [Ok(vec![vec![Datum::MinNotNull]])].into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error = write_connection_result_set_to_sink(
        &mut source,
        &mut sink,
        ResultSetOptions::default(),
        32,
    )
    .unwrap_err();
    assert_eq!(error.cause.message, "cannot render MinNotNull as a SQL row");
    assert!(!error.retryable);
    assert!(error.bytes_escaped);
    assert_eq!(source.log, ["next", "columns", "finish", "close"]);
    assert_eq!(source.close_calls, 1);
}

#[test]
fn caller_owned_sink_receives_packets_without_a_response_vec() {
    let mut source = Source {
        events: [Ok(vec![vec![Datum::Int(7)]]), Ok(Vec::new())].into(),
        ..Source::default()
    };
    let mut sink = CountingSink::default();
    let outcome =
        write_connection_result_set_to_sink(&mut source, &mut sink, ResultSetOptions::default(), 1)
            .unwrap();
    assert_eq!(outcome.rows_written, 1);
    assert_eq!(outcome.packets_written, sink.packets);
    assert_eq!(sink.flushes, 1);
    assert_eq!(source.log, ["next", "columns", "next", "finish", "close"]);
    assert_eq!(source.close_calls, 1);
}

#[test]
fn binary_rows_reuse_one_encoding_buffer_across_batches() {
    #[derive(Default)]
    struct RowBufferSink {
        packets: usize,
        row_buffers: Vec<usize>,
    }
    impl ResultSetSink for RowBufferSink {
        fn write_payload(&mut self, payload: &[u8]) -> Result<(), SinkWriteError> {
            // One-column binary LONG rows have a header, bitmap and four bytes.
            if payload.len() == 6 && payload[0] == 0 {
                self.row_buffers.push(payload.as_ptr() as usize);
            }
            self.packets += 1;
            Ok(())
        }
        fn packets_written(&self) -> usize {
            self.packets
        }
    }
    let source = Source {
        events: [
            Ok(vec![vec![Datum::Int(7)], vec![Datum::Int(8)]]),
            Ok(vec![vec![Datum::Int(9)], vec![Datum::Int(10)]]),
        ]
        .into(),
        ..Source::default()
    };
    let mut source = source.native();
    let mut sink = RowBufferSink::default();
    let outcome = tidb_server::connection_resultset::write_connection_binary_result_set_to_sink(
        &mut source,
        &mut sink,
        ResultSetOptions::default(),
        2,
    )
    .unwrap();
    assert_eq!(outcome.rows_written, 4);
    assert_eq!(sink.row_buffers.len(), 4);
    assert!(sink
        .row_buffers
        .iter()
        .all(|ptr| *ptr == sink.row_buffers[0]));
    assert_eq!(source.close_calls, 1);
}

#[test]
fn binary_row_errors_preserve_preceding_rows_and_reject_extra_cells() {
    for invalid_row in [
        vec![],
        vec![Datum::Int(8), Datum::Int(9)],
        vec![Datum::MinNotNull],
    ] {
        let mut source = Source {
            events: [Ok(vec![vec![Datum::Int(7)], invalid_row])].into(),
            ..Source::default()
        };
        let mut sink = Sink::default();
        let error = tidb_server::connection_resultset::write_connection_binary_result_set_to_sink(
            &mut source,
            &mut sink,
            ResultSetOptions::default(),
            32,
        )
        .unwrap_err();
        assert!(!error.retryable);
        assert!(error.bytes_escaped);
        assert_eq!(source.log, ["next", "columns", "finish", "close"]);
        assert_eq!(sink.payloads.len(), 4, "metadata and exactly the valid row");
        assert_eq!(sink.payloads.last().unwrap(), &[0, 0, 7, 0, 0, 0]);
    }
}

#[test]
fn finish_error_suppresses_terminal_eof_and_write_failure_is_nonretryable() {
    let mut source = Source {
        finish_error: Some("finish failed".to_owned()),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error =
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 32).unwrap_err();
    assert_eq!(error.cause.message, "finish failed");
    assert!(!error.retryable);
    // The third packet is the metadata terminator and is itself an EOF packet.
    // A successful empty result has a fourth, terminal EOF packet; Finish
    // failure must stop before that packet is emitted.
    assert_eq!(sink.payloads.len(), 3);
    assert_eq!(sink.payloads.last().unwrap()[0], 0xfe);

    let mut source = Source::default();
    let mut sink = Sink {
        fail_at: Some(0),
        ..Sink::default()
    };
    let error =
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 32).unwrap_err();
    assert!(!error.retryable);
    assert!(error.bytes_escaped);
}

/// A `NULL` cell is the one-byte `0xfb` sentinel in a text-protocol row, per
/// MySQL's `ProtocolText::ResultsetRow`. It is distinct from the empty string,
/// which is a zero-length-encoded string (`0x00`), so a client can tell them
/// apart.
#[test]
fn a_null_cell_is_the_text_protocol_0xfb_sentinel() {
    let mut source = Source {
        columns: Some(vec![typed_column(TYPE_VAR_STRING, 0)]),
        events: [Ok(vec![
            vec![Datum::Null],
            vec![Datum::new_bytes_datum(Vec::new())],
            vec![Datum::new_string_datum("7")],
        ])]
        .into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let outcome = write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 8)
        .expect("rows write");
    assert_eq!(outcome.rows_written, 3);

    // Column count, one column definition, EOF, then the three row packets.
    let rows = &sink.payloads[sink.payloads.len() - 4..sink.payloads.len() - 1];
    assert_eq!(rows[0], vec![0xfb], "NULL is the bare 0xfb sentinel");
    assert_eq!(
        rows[1],
        vec![0x00],
        "an empty string is a zero-length string"
    );
    assert_eq!(rows[2], vec![0x01, b'7']);
}

#[test]
fn text_rows_use_column_type_and_precision_metadata() {
    let duration = MySqlDuration::from_nanoseconds(
        (11 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000 + 123_456_000,
        6,
    )
    .unwrap();
    let mut source = Source {
        columns: Some(vec![
            typed_column(TYPE_DOUBLE, 2),
            typed_column(TYPE_YEAR, 0),
            typed_column(TYPE_DURATION, 0),
        ]),
        events: [
            Ok(vec![vec![
                Datum::new_real(2.2),
                Datum::new_int(0),
                Datum::new_duration(duration),
            ]]),
            Ok(Vec::new()),
        ]
        .into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 8).unwrap();

    let row = &sink.payloads[sink.payloads.len() - 2];
    assert_eq!(row, b"\x042.20\x040000\x0811:30:45");
}

#[test]
fn unsupported_column_type_fails_before_a_row_packet_is_written() {
    let mut source = Source {
        columns: Some(vec![typed_column(TYPE_GEOMETRY, 0)]),
        events: [Ok(vec![vec![Datum::new_bytes_datum(b"point".to_vec())]])].into(),
        ..Source::default()
    };
    let mut sink = Sink::default();
    let error =
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 8).unwrap_err();

    assert_eq!(error.cause.message, "invalid type 255");
    assert_eq!(error.cause.code, tidb_errno::errcode::ErrInvalidType);
    assert!(!error.retryable);
    assert!(error.bytes_escaped, "metadata was already written");
    assert_eq!(sink.payloads.len(), 3, "no row packet or terminal EOF");
}

#[test]
fn text_rows_connect_every_supported_datum_family_to_the_wire_formatter() {
    let mut unsigned = typed_column(TYPE_LONGLONG, 0);
    unsigned.field_type.flags = UNSIGNED_FLAG;
    let columns = vec![
        typed_column(TYPE_LONG, 0),
        unsigned,
        typed_column(TYPE_FLOAT, 2),
        typed_column(TYPE_NEW_DECIMAL, 0),
        typed_column(TYPE_VAR_STRING, 0),
        typed_column(TYPE_BIT, 0),
        typed_column(TYPE_DATETIME, 0),
        typed_column(TYPE_ENUM, 0),
        typed_column(TYPE_SET, 0),
        typed_column(TYPE_JSON, 0),
        typed_column(TYPE_TIDB_VECTOR_FLOAT32, 0),
    ];
    let row = vec![
        Datum::new_int(-10),
        Datum::new_uint(u64::MAX),
        Datum::new_float32_from_f64(1.2),
        Datum::new_decimal(Decimal::from_literal("1.2300")),
        Datum::new_string_datum(b"bar".to_vec()),
        Datum::new_mysql_bit(BinaryLiteral::from(vec![1, 2])),
        Datum::new_time(
            Time::new(
                CoreTime::from_date(2017, 1, 6, 3, 4, 5, 0),
                TimeType::DateTime,
                0,
            )
            .unwrap(),
        ),
        Datum::new_enum(MysqlEnum::new("ename", 1), Collation::DEFAULT),
        Datum::new_set(MysqlSet::new("sname", 1), Collation::DEFAULT),
        Datum::new_json(BinaryJSON::parse(r#"{"a": 1}"#).unwrap()),
        Datum::new_vector_float32(VectorFloat32::parse("[1,2]").unwrap()),
    ];
    let mut expected = Vec::new();
    for value in [
        b"-10".as_slice(),
        b"18446744073709551615",
        b"1.20",
        b"1.2300",
        b"bar",
        &[1, 2],
        b"2017-01-06 03:04:05",
        b"ename",
        b"sname",
        br#"{"a": 1}"#,
        b"[1,2]",
    ] {
        append_length_encoded_bytes(&mut expected, Some(value));
    }
    for native in [false, true] {
        let mut source = Source {
            columns: Some(columns.clone()),
            events: [Ok(vec![row.clone()]), Ok(Vec::new())].into(),
            ..Source::default()
        };
        if native {
            source = source.native();
        }
        let mut sink = Sink::default();
        write_result_set(&mut source, &mut sink, ResultSetOptions::default(), 8).unwrap();

        assert_eq!(sink.payloads[sink.payloads.len() - 2], expected);
    }
}

#[test]
fn metadata_headers_reuse_one_scratch_buffer_across_columns_in_text_and_binary() {
    #[derive(Default)]
    struct HeaderBufferSink {
        ptrs: Vec<usize>,
        payloads: Vec<Vec<u8>>,
    }

    impl ResultSetSink for HeaderBufferSink {
        fn write_payload(&mut self, payload: &[u8]) -> Result<(), SinkWriteError> {
            self.ptrs.push(payload.as_ptr() as usize);
            self.payloads.push(payload.to_vec());
            Ok(())
        }

        fn packets_written(&self) -> usize {
            self.payloads.len()
        }
    }

    let columns: Vec<ResultFieldMetadata> = (0..8)
        .map(|index| {
            let mut field = column();
            field.name = format!("c{index:02}").into();
            field
        })
        .collect();
    let row: Vec<Datum> = (0..8).map(|index| Datum::Int(100 + index)).collect();

    for deprecate_eof in [false, true] {
        let mut options = ResultSetOptions::default();
        options.deprecate_eof = deprecate_eof;
        let expected_meta_packets = if deprecate_eof { 9 } else { 10 };

        let converted = tidb_server::column_convert::convert_column_infos(&columns);
        let mut text_ref =
            tidb_server::resultset_stream::ResultSetStream::new(converted.clone(), options.clone());
        let expected_text_meta = text_ref.metadata_packets().unwrap();
        let mut binary_ref =
            tidb_server::prepared_statement::BinaryResultSetStream::new(converted, options.clone())
                .unwrap();
        let expected_binary_meta = binary_ref.metadata_packets().unwrap();
        assert_eq!(expected_text_meta.len(), expected_meta_packets);
        assert_eq!(expected_binary_meta, expected_text_meta);

        for (is_binary, native) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut source = Source {
                columns: Some(columns.clone()),
                events: [Ok(vec![row.clone()]), Ok(Vec::new())].into(),
                ..Source::default()
            };
            if native {
                source = source.native();
            }
            let mut sink = HeaderBufferSink::default();
            let outcome = if is_binary {
                tidb_server::connection_resultset::write_connection_binary_result_set_to_sink(
                    &mut source,
                    &mut sink,
                    options.clone(),
                    8,
                )
                .unwrap()
            } else {
                write_result_set(&mut source, &mut sink, options.clone(), 8).unwrap()
            };
            assert_eq!(outcome.rows_written, 1);
            assert_eq!(
                &sink.payloads[..expected_meta_packets],
                expected_text_meta.as_slice(),
                "wire parity mismatch for binary={is_binary} native={native} deprecate_eof={deprecate_eof}"
            );
            let meta_ptrs = &sink.ptrs[..expected_meta_packets];
            assert!(
                meta_ptrs.iter().all(|ptr| *ptr == meta_ptrs[0]),
                "metadata header packets must reuse one scratch buffer (binary={is_binary} native={native} deprecate_eof={deprecate_eof}), got {meta_ptrs:x?}"
            );
            if is_binary || native {
                assert!(
                    sink.ptrs.iter().all(|ptr| *ptr == sink.ptrs[0]),
                    "metadata, rows, and terminal EOF should reuse one scratch buffer (binary={is_binary} native={native}), got {:x?}",
                    sink.ptrs
                );
            }
        }
    }
}

#[test]
fn metadata_partial_write_failure_reports_bytes_escaped_after_first_header_frame() {
    let columns: Vec<ResultFieldMetadata> = (0..4)
        .map(|index| {
            let mut field = column();
            field.name = format!("c{index:02}").into();
            field
        })
        .collect();
    let row: Vec<Datum> = (0..4).map(|index| Datum::Int(index)).collect();

    for deprecate_eof in [false, true] {
        let mut options = ResultSetOptions::default();
        options.deprecate_eof = deprecate_eof;
        for fail_at in [1usize, 3usize] {
            for (is_binary, native) in [(false, false), (false, true), (true, false), (true, true)]
            {
                let mut source = Source {
                    columns: Some(columns.clone()),
                    events: [Ok(vec![row.clone()]), Ok(Vec::new())].into(),
                    ..Source::default()
                };
                if native {
                    source = source.native();
                }
                let mut sink = Sink {
                    fail_at: Some(fail_at),
                    ..Sink::default()
                };
                let error = if is_binary {
                    tidb_server::connection_resultset::write_connection_binary_result_set_to_sink(
                        &mut source,
                        &mut sink,
                        options.clone(),
                        8,
                    )
                    .unwrap_err()
                } else {
                    write_result_set(&mut source, &mut sink, options.clone(), 8).unwrap_err()
                };
                assert!(
                    !error.retryable,
                    "failure after header frame escaped must not be retryable"
                );
                assert!(
                    error.bytes_escaped,
                    "failure after header frame escaped must report bytes_escaped"
                );
                assert_eq!(sink.payloads.len(), fail_at);
            }
        }
    }
}

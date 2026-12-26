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

use std::collections::VecDeque;
use std::time::Duration;

use tidb_charset::Collation;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{
    BinaryJSON, BinaryLiteral, CoreTime, Datum, Decimal, FieldType, MySqlDuration, MysqlEnum,
    MysqlSet, Time, TimeType, VectorFloat32,
};
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};
use tidb_format_textrow::{
    TYPE_DATETIME, TYPE_DOUBLE, TYPE_DURATION, TYPE_FLOAT, TYPE_GEOMETRY, TYPE_LONG, TYPE_LONGLONG,
    TYPE_NEW_DECIMAL, TYPE_YEAR, UNSIGNED_FLAG,
};
use tidb_server::resultset::ResultSetOptions;
use tidb_server::resultset_writer::{write_result_set, ResultSetSink, ResultSetWriteError};
use tidb_server_internal_column::{
    TYPE_BIT, TYPE_ENUM, TYPE_JSON, TYPE_SET, TYPE_TIDB_VECTOR_FLOAT32, TYPE_VAR_STRING,
};
use tidb_server_internal_dump::append_length_encoded_bytes;
use tidb_session::domain::resultset_source::{ResultSetSource, StatementStatus};
use tidb_terror::MysqlError;

use crate::result_rows::fill;

/// A result set that answers each `Next` with the next batch and logs its
/// calls.
struct Source {
    batches: VecDeque<Result<Vec<Vec<Datum>>, MysqlError>>,
    columns: Vec<ResultFieldMetadata>,
    field_types: Vec<FieldType>,
    log: Vec<&'static str>,
    finish_error: Option<MysqlError>,
    close_error: Option<MysqlError>,
    live_status: bool,
    pull_delay: Duration,
    write_sql_resp: Option<Duration>,
}

impl Source {
    fn new(
        columns: Vec<ResultFieldMetadata>,
        batches: impl IntoIterator<Item = Result<Vec<Vec<Datum>>, MysqlError>>,
    ) -> Self {
        let field_types = columns
            .iter()
            .map(|column| {
                let mut field = FieldType::new(column.field_type.code);
                field.add_flags(u32::from(column.field_type.flags));
                field.set_decimal(column.field_type.decimal.map_or(-1, i64::from));
                field
            })
            .collect();
        Self {
            batches: batches.into_iter().collect(),
            columns,
            field_types,
            log: Vec::new(),
            finish_error: None,
            close_error: None,
            live_status: false,
            pull_delay: Duration::ZERO,
            write_sql_resp: None,
        }
    }

    /// One LONG column.
    fn long(batches: impl IntoIterator<Item = Result<Vec<Vec<Datum>>, MysqlError>>) -> Self {
        Self::new(vec![typed_column(TYPE_LONG, 0)], batches)
    }
}

impl ResultSetSource for Source {
    fn statement_status(&self) -> Option<StatementStatus<'_>> {
        self.live_status.then(|| StatementStatus {
            warnings: if self.log.contains(&"finish") { 7 } else { 3 },
            status: tidb_variable::wire_status::WireStatus::AUTOCOMMIT,
            affected_rows: 0,
            last_insert_id: 0,
            info: &[],
        })
    }

    fn new_chunk(&self) -> Chunk {
        Chunk::new(&self.field_types, 8, 8)
    }

    fn field_types(&self) -> &[FieldType] {
        &self.field_types
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), MysqlError> {
        self.log.push("next");
        tidb_goruntime::proc::sleep(self.pull_delay);
        fill(chunk, self.batches.pop_front().unwrap_or(Ok(Vec::new()))?);
        Ok(())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, MysqlError> {
        self.log.push("columns");
        Ok(self.columns.clone())
    }

    fn finish(&mut self) -> Result<(), MysqlError> {
        self.log.push("finish");
        self.finish_error.clone().map_or(Ok(()), Err)
    }

    fn close(&mut self) -> Result<(), MysqlError> {
        self.log.push("close");
        self.close_error.clone().map_or(Ok(()), Err)
    }

    fn add_write_sql_resp_duration(&mut self, duration: Duration) {
        assert!(self.write_sql_resp.replace(duration).is_none());
    }
}

#[derive(Default)]
struct Sink {
    payloads: Vec<Vec<u8>>,
    /// Where each payload's buffer was.
    buffers: Vec<usize>,
    fail_at: Option<usize>,
    flushes: usize,
}

impl ResultSetSink for Sink {
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), MysqlError> {
        if self.fail_at == Some(self.payloads.len()) {
            return Err("write failed".into());
        }
        self.payloads.push(payload.to_vec());
        self.buffers.push(payload.as_ptr() as usize);
        Ok(())
    }

    fn flush(&mut self) -> Result<(), MysqlError> {
        self.flushes += 1;
        Ok(())
    }
}

fn typed_column(type_code: u8, decimal: u8) -> ResultFieldMetadata {
    ResultFieldMetadata {
        schema: Default::default(),
        table: Default::default(),
        org_table: Default::default(),
        name: "a".into(),
        org_name: Default::default(),
        empty_org_name: true,
        field_type: ResultFieldTypeMetadata {
            code: tidb_datatype::FieldTypeCode::from_mysql_type(type_code),
            flags: 0,
            flen: Some(11),
            decimal: Some(decimal),
            collation: Collation::Binary,
        },
    }
}

fn write(source: &mut Source, sink: &mut Sink, binary: bool) -> Result<(), ResultSetWriteError> {
    write_result_set(source, sink, ResultSetOptions::default(), binary)
}

/// Go pkg/expression/builtin_math_test.go: TestCot, carried through both
/// result protocols without changing code, SQLSTATE or message.
#[test]
fn a_failed_first_next_may_run_again_and_writes_nothing() {
    for binary in [false, true] {
        let expected = MysqlError::from_terror(
            &tidb_datatype::types_errors::ERR_OVERFLOW
                .gen_with_stack("DOUBLE value is out of range in 'cot(0)'"),
        );
        let mut source = Source::long([Err(expected.clone())]);
        let mut sink = Sink::default();
        let error = write(&mut source, &mut sink, binary).unwrap_err();
        assert_eq!(error.cause, expected);
        assert_eq!(error.cause.state, *b"22003");
        assert!(error.retryable);
        assert!(sink.payloads.is_empty());
        assert_eq!(sink.flushes, 0);
        assert_eq!(source.log, ["next", "close"]);
    }
}

#[test]
fn an_empty_result_has_columns_and_both_terminators() {
    for binary in [false, true] {
        let mut source = Source::long([]);
        source.live_status = true;
        let mut sink = Sink::default();
        let options = ResultSetOptions {
            // The command's own "more results" flag stays.
            status_flags: 8,
            ..ResultSetOptions::default()
        };
        write_result_set(&mut source, &mut sink, options, binary).unwrap();
        assert_eq!(source.log, ["next", "columns", "finish", "close"]);
        assert_eq!(sink.flushes, 1);
        assert_eq!(sink.payloads.len(), 4);
        assert_eq!(sink.payloads[0], [1]);
        // The warnings are read when each terminator is written.
        assert_eq!(sink.payloads[2], [0xfe, 3, 0, 10, 0]);
        assert_eq!(sink.payloads[3], [0xfe, 7, 0, 10, 0]);
    }
}

/// `ClientDeprecateEOF` drops the terminator of the columns.
#[test]
fn deprecate_eof_has_one_terminator() {
    for binary in [false, true] {
        let mut source = Source::long([]);
        let mut sink = Sink::default();
        let options = ResultSetOptions {
            status_flags: 2,
            deprecate_eof: true,
            ..ResultSetOptions::default()
        };
        write_result_set(&mut source, &mut sink, options, binary).unwrap();
        assert_eq!(sink.payloads.len(), 3);
        assert_eq!(sink.payloads[2], [0xfe, 0, 0, 2, 0, 0, 0]);
    }
}

#[test]
fn a_later_error_may_not_run_again() {
    for binary in [false, true] {
        let mut source = Source::long([
            Ok(vec![vec![Datum::Int(7)]]),
            Err("second next failed".into()),
        ]);
        let mut sink = Sink::default();
        let error = write(&mut source, &mut sink, binary).unwrap_err();
        assert_eq!(error, MysqlError::from("second next failed").into());
        assert_eq!(source.log, ["next", "columns", "next", "close"]);
        let row: &[u8] = if binary { &[0, 0, 7, 0, 0, 0] } else { b"\x017" };
        assert_eq!(sink.payloads[3], row);

        // Neither may a failed Finish, which leaves out the terminator.
        let mut source = Source::long([]);
        source.finish_error = Some("finish failed".into());
        let mut sink = Sink::default();
        let error = write(&mut source, &mut sink, binary).unwrap_err();
        assert_eq!(error, MysqlError::from("finish failed").into());
        assert_eq!(source.log, ["next", "columns", "finish", "close"]);
        assert_eq!(sink.payloads.len(), 3);
    }
}

/// Go's `defer rs.Close()` drops the error: the client already has the whole
/// result.
#[test]
fn a_failed_close_does_not_fail_the_written_result() {
    for binary in [false, true] {
        let mut source = Source::long([Ok(vec![vec![Datum::Int(7)]])]);
        source.close_error = Some("close failed".into());
        let mut sink = Sink::default();
        assert_eq!(write(&mut source, &mut sink, binary), Ok(()));
        assert_eq!(source.log, ["next", "columns", "next", "finish", "close"]);
        assert_eq!(sink.payloads.len(), 5);
    }
}

#[test]
fn a_failed_write_ends_the_result() {
    // The number of columns, a column, a terminator and a row.
    for fail_at in 0..4 {
        for binary in [false, true] {
            let mut source = Source::long([Ok(vec![vec![Datum::Int(7)]])]);
            let mut sink = Sink {
                fail_at: Some(fail_at),
                ..Sink::default()
            };
            let error = write(&mut source, &mut sink, binary).unwrap_err();
            assert_eq!(error, MysqlError::from("write failed").into());
            assert_eq!(sink.payloads.len(), fail_at);
            assert_eq!(source.log, ["next", "columns", "close"]);
        }
    }
}

/// Go's `DumpTextRow` and `DumpBinaryRow` both return `err.ErrInvalidType`.
#[test]
fn an_unsupported_column_type_fails_at_its_first_row() {
    for binary in [false, true] {
        let mut source = Source::new(
            vec![typed_column(TYPE_GEOMETRY, 0)],
            [Ok(vec![vec![Datum::new_bytes_datum(b"point".to_vec())]])],
        );
        let mut sink = Sink::default();
        let error = write(&mut source, &mut sink, binary).unwrap_err();
        assert_eq!(error.cause.message, "invalid type 255");
        assert_eq!(error.cause.code, tidb_errno::errcode::ErrInvalidType);
        assert!(!error.retryable);
        assert_eq!(sink.payloads.len(), 3, "no row and no terminator");
    }
}

/// NULL is the bare `0xfb`, the empty string a zero length.
#[test]
fn null_and_the_empty_string_differ_in_a_text_row() {
    let mut source = Source::new(
        vec![typed_column(TYPE_VAR_STRING, 0)],
        [Ok(vec![
            vec![Datum::Null],
            vec![Datum::new_bytes_datum(Vec::new())],
            vec![Datum::new_string_datum("7")],
        ])],
    );
    let mut sink = Sink::default();
    write(&mut source, &mut sink, false).unwrap();
    assert_eq!(sink.payloads[3..6], [&[0xfb][..], &[0], &[1, b'7']]);
}

#[test]
fn text_rows_use_column_type_and_precision_metadata() {
    let duration = MySqlDuration::from_nanoseconds(
        (11 * 60 * 60 + 30 * 60 + 45) * 1_000_000_000 + 123_456_000,
        6,
    )
    .unwrap();
    let mut source = Source::new(
        vec![
            typed_column(TYPE_DOUBLE, 2),
            typed_column(TYPE_YEAR, 0),
            typed_column(TYPE_DURATION, 0),
        ],
        [Ok(vec![vec![
            Datum::new_real(2.2),
            Datum::new_int(0),
            Datum::new_duration(duration),
        ]])],
    );
    let mut sink = Sink::default();
    write(&mut source, &mut sink, false).unwrap();
    assert_eq!(sink.payloads[sink.payloads.len() - 2], b"\x042.20\x040000\x0811:30:45");
}

#[test]
fn a_text_row_holds_a_value_of_every_type() {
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
    let mut source = Source::new(columns, [Ok(vec![row])]);
    let mut sink = Sink::default();
    write(&mut source, &mut sink, false).unwrap();
    assert_eq!(sink.payloads[sink.payloads.len() - 2], expected);
}

/// Go's `writeChunks` writes every packet through one buffer.
#[test]
fn every_packet_is_encoded_in_one_buffer() {
    for binary in [false, true] {
        let columns = vec![typed_column(TYPE_LONG, 0); 8];
        let row: Vec<Datum> = (0..8).map(|index| Datum::Int(100 + index)).collect();
        let mut source = Source::new(
            columns,
            [Ok(vec![row.clone(), row.clone()]), Ok(vec![row])],
        );
        let mut sink = Sink::default();
        write(&mut source, &mut sink, binary).unwrap();
        assert_eq!(sink.payloads.len(), 1 + 8 + 1 + 3 + 1);
        assert!(sink.buffers.iter().all(|buffer| *buffer == sink.buffers[0]));
    }
}

/// Go `writeChunks`: `WriteSQLRespDuration` is the writer's own time (columns,
/// rows and the terminators), not that of `rs.Next`.
#[test]
fn the_statement_learns_the_write_time_without_its_pulls() {
    let pull_delay = Duration::from_millis(30);
    let mut source = Source::long([
        Ok(vec![vec![Datum::Int(1)], vec![Datum::Int(2)]]),
        Ok(vec![vec![Datum::Int(3)]]),
    ]);
    source.pull_delay = pull_delay;
    let started = tidb_goruntime::time::Instant::now();
    write(&mut source, &mut Sink::default(), true).unwrap();
    let total = started.elapsed();
    let write = source.write_sql_resp.expect("the writer reported its time");
    assert!(write > Duration::ZERO);
    assert!(write + pull_delay * 3 <= total, "{write:?} of {total:?}");
}

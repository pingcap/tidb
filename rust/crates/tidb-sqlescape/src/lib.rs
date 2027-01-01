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

//! SQL argument escaping and formatting.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use chrono::{Datelike, NaiveDateTime, Timelike};
use memchr::memchr;
use std::borrow::Cow;
use std::fmt;
use std::io::Write;
use tidb_goruntime::go_hex;
use tidb_go_strconv::append_float;

/// One dynamically typed `%?` or `%n` argument, of borrowed or owned text.
#[derive(Clone, Debug, PartialEq)]
pub enum SqlArg<'a> {
    /// Go's nil interface.
    Null,
    /// Any signed integer kind, including named signed types.
    Signed(i64),
    /// Any unsigned integer kind, including named unsigned types.
    Unsigned(u64),
    /// A float32 value, formatted with its 32-bit domain.
    Float32(f32),
    /// A float64 value.
    Float64(f64),
    /// A boolean rendered as `1` or `0`.
    Bool(bool),
    /// Go's zero `time.Time` when `None`, otherwise wall-clock fields.
    Time(Option<NaiveDateTime>),
    /// `json.RawMessage`, quoted without the `_binary` introducer.
    RawJson(Cow<'a, [u8]>),
    /// A byte slice; `None` distinguishes nil from a present empty slice.
    Bytes(Option<Cow<'a, [u8]>>),
    /// A string or named string type. Go strings may contain arbitrary bytes.
    String(Cow<'a, [u8]>),
    /// A comma-separated sequence of quoted strings.
    Strings(&'a [&'a [u8]]),
    /// A comma-separated sequence of float32 values.
    Float32s(&'a [f32]),
    /// A comma-separated sequence of float64 values.
    Float64s(&'a [f64]),
    /// An unsupported dynamic value with its Go-like diagnostic spelling.
    Unsupported(&'a str),
}

macro_rules! signed_arg {
    ($($type:ty),+ $(,)?) => {
        $(
            impl From<$type> for SqlArg<'_> {
                fn from(value: $type) -> Self {
                    Self::Signed(value as i64)
                }
            }
        )+
    };
}

macro_rules! unsigned_arg {
    ($($type:ty),+ $(,)?) => {
        $(
            impl From<$type> for SqlArg<'_> {
                fn from(value: $type) -> Self {
                    Self::Unsigned(value as u64)
                }
            }
        )+
    };
}

signed_arg!(i8, i16, i32, i64, isize);
unsigned_arg!(u8, u16, u32, u64, usize);

impl From<bool> for SqlArg<'_> {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<f32> for SqlArg<'_> {
    fn from(value: f32) -> Self {
        Self::Float32(value)
    }
}

impl From<f64> for SqlArg<'_> {
    fn from(value: f64) -> Self {
        Self::Float64(value)
    }
}

/// Go's `time.Time` argument, which reads its own zone's clock, and whose zero
/// (January 1, year 1, UTC) is [`SqlArg::Time`]'s `None`.
impl<Tz: chrono::TimeZone> From<chrono::DateTime<Tz>> for SqlArg<'_> {
    fn from(value: chrono::DateTime<Tz>) -> Self {
        let zero = chrono::NaiveDate::from_ymd_opt(1, 1, 1).and_then(|date| date.and_hms_opt(0, 0, 0));
        Self::Time((Some(value.naive_utc()) != zero).then(|| value.naive_local()))
    }
}

impl<'a> From<&'a str> for SqlArg<'a> {
    fn from(value: &'a str) -> Self {
        Self::string(value.as_bytes())
    }
}

impl<'a> From<&'a String> for SqlArg<'a> {
    fn from(value: &'a String) -> Self {
        Self::string(value.as_bytes())
    }
}

impl<'a> From<&'a [u8]> for SqlArg<'a> {
    fn from(value: &'a [u8]) -> Self {
        Self::string(value)
    }
}

impl From<String> for SqlArg<'_> {
    fn from(value: String) -> Self {
        Self::String(value.into_bytes().into())
    }
}

impl<'a> SqlArg<'a> {
    /// A string's bytes.
    #[must_use]
    pub const fn string(value: &'a [u8]) -> Self {
        Self::String(Cow::Borrowed(value))
    }

    /// A byte slice, NULL when it is nil.
    #[must_use]
    pub const fn bytes(value: Option<&'a [u8]>) -> Self {
        match value {
            Some(value) => Self::Bytes(Some(Cow::Borrowed(value))),
            None => Self::Bytes(None),
        }
    }

    /// A `json.RawMessage`'s bytes.
    #[must_use]
    pub const fn raw_json(value: &'a [u8]) -> Self {
        Self::RawJson(Cow::Borrowed(value))
    }
}

/// Formatting failures from [`escape_sql`] and [`format_sql`].
#[derive(Debug)]
pub enum EscapeError {
    /// A format specifier did not have a corresponding argument.
    MissingArgument {
        /// One-based position of the required argument.
        position: usize,
        /// Total number supplied.
        supplied: usize,
    },
    /// `%n` received something other than a string.
    IdentifierType(String),
    /// `%?` received an unsupported dynamic kind.
    UnsupportedArgument {
        /// One-based argument position.
        position: usize,
        /// Diagnostic representation of the value.
        value: String,
    },
    /// The destination writer failed.
    Write(std::io::Error),
}

impl fmt::Display for EscapeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingArgument { position, supplied } => write!(
                formatter,
                "missing arguments, need {position}-th arg, but only got {supplied} args"
            ),
            Self::IdentifierType(value) => {
                write!(formatter, "expect a string identifier, got {value}")
            }
            Self::UnsupportedArgument { position, value } => {
                write!(formatter, "unsupported {position}-th argument: {value}")
            }
            Self::Write(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for EscapeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Write(error) => Some(error),
            _ => None,
        }
    }
}

fn reserve_buffer(buffer: &mut Vec<u8>, append_size: usize) {
    let new_size = buffer
        .len()
        .checked_add(append_size)
        .expect("SQL escape buffer length overflow");
    if buffer.capacity() < new_size {
        // Go grows to twice the used length plus the requested append.
        buffer.reserve_exact(new_size);
    }
    buffer.resize(new_size, 0);
}

// Zero marks a literal byte. Every MySQL backslash escape has a nonzero code.
const ESCAPE_CODES: [u8; 256] = {
    let mut codes = [0; 256];
    codes[0] = b'0';
    codes[b'\n' as usize] = b'n';
    codes[b'\r' as usize] = b'r';
    codes[0x1a] = b'Z';
    codes[b'\'' as usize] = b'\'';
    codes[b'"' as usize] = b'"';
    codes[b'\\' as usize] = b'\\';
    codes
};

fn escape_bytes_backslash(buffer: &mut Vec<u8>, value: &[u8]) {
    if value.len() >= 128 {
        escape_long(buffer, value);
    } else {
        escape_scalar(buffer, value);
    }
}

fn may_need_escape(block: &[u8; 16]) -> bool {
    block.iter().fold(false, |found, &b| {
        found | (b < b' ') | (b == b'\'') | (b == b'"') | (b == b'\\')
    })
}

fn escape_long(buffer: &mut Vec<u8>, value: &[u8]) {
    let (mut blocks, tail) = value.as_chunks::<16>();
    while !blocks.is_empty() {
        let clean = blocks
            .iter()
            .position(may_need_escape)
            .unwrap_or(blocks.len());
        buffer.extend_from_slice(blocks[..clean].as_flattened());
        blocks = &blocks[clean..];
        if blocks.is_empty() {
            break;
        }
        // Nearby escapes are cheaper to encode together. Resume the bulk
        // scan after a bounded run so a subsequent literal tail is still copied.
        let dirty = if blocks.get(1).is_some_and(may_need_escape) {
            blocks.len().min(64)
        } else {
            1
        };
        escape_scalar(buffer, blocks[..dirty].as_flattened());
        blocks = &blocks[dirty..];
    }
    escape_scalar(buffer, tail);
}

fn escape_scalar(buffer: &mut Vec<u8>, value: &[u8]) {
    if value.len() <= 4 {
        for &byte in value {
            let code = ESCAPE_CODES[usize::from(byte)];
            if code != 0 {
                buffer.extend_from_slice(&[b'\\', code]);
            } else {
                buffer.push(byte);
            }
        }
        return;
    }
    if value.len() <= 32 {
        let mut short = [0; 64];
        let len = write_escaped(&mut short, value);
        buffer.extend_from_slice(&short[..len]);
        return;
    }
    let start = buffer.len();
    let escaped_capacity = value
        .len()
        .checked_mul(2)
        .expect("SQL escape input length overflow");
    reserve_buffer(buffer, escaped_capacity);
    let len = write_escaped(&mut buffer[start..], value);
    buffer.truncate(start + len);
}

// Each byte needs at most two output slots. For a literal the next input
// overwrites the unused second slot, so both cases share one bounds check.
fn write_escaped(output: &mut [u8], value: &[u8]) -> usize {
    let mut position = 0;
    for &byte in value {
        let out = &mut output[position..position + 2];
        let code = ESCAPE_CODES[usize::from(byte)];
        out[0] = if code == 0 { byte } else { b'\\' };
        out[1] = code;
        position += 1 + usize::from(code != 0);
    }
    position
}

/// Escapes one Go string using MySQL backslash sequences.
pub fn escape_string(value: impl AsRef<[u8]>) -> Vec<u8> {
    let value = value.as_ref();
    if value.is_empty() {
        return Vec::new();
    }
    let mut buffer = Vec::with_capacity(if value.len() <= 32 {
        2 * value.len()
    } else {
        0
    });
    escape_bytes_backslash(&mut buffer, value);
    buffer
}

fn format_go_float64(value: f64) -> String {
    tidb_go_strconv::format_float(value, b'g', -1, 64)
}

fn format_go_float32(value: f32) -> String {
    tidb_go_strconv::format_float(f64::from(value), b'g', -1, 32)
}

/// Go `v.Format("2006-01-02 15:04:05.999999")`, or the zero date.
fn append_time(buffer: &mut Vec<u8>, value: Option<NaiveDateTime>) {
    let Some(value) = value else {
        buffer.extend_from_slice(b"'0000-00-00'");
        return;
    };
    const WRITTEN: &str = "a Vec takes every write";
    let (date, time) = (value.date(), value.time());
    write!(buffer, "'{:04}-{:02}-{:02} ", date.year(), date.month(), date.day()).expect(WRITTEN);
    write!(buffer, "{:02}:{:02}:{:02}", time.hour(), time.minute(), time.second()).expect(WRITTEN);
    let micros = time.nanosecond() / 1_000;
    if micros != 0 {
        write!(buffer, ".{micros:06}").expect(WRITTEN);
        while buffer.ends_with(b"0") {
            buffer.pop();
        }
    }
    buffer.push(b'\'');
}

fn append_floats<T: Copy + Into<f64>>(
    buffer: &mut Vec<u8>,
    values: &[T],
    bit_size: u32,
    separator: u8,
) {
    for (index, value) in values.iter().enumerate() {
        if index != 0 {
            buffer.push(separator);
        }
        append_float(buffer, (*value).into(), b'g', -1, bit_size);
    }
}

/// Go's `%v` spelling of an argument, used by the `%n` type error. Go prints
/// the dynamic value itself, so a byte slice reads as its decimal element
/// list and a string reads as its raw bytes.
fn go_value_string(argument: &SqlArg<'_>) -> String {
    fn byte_list(value: &[u8]) -> String {
        let mut out = String::with_capacity(2 + 4 * value.len());
        out.push('[');
        let mut digits = itoa::Buffer::new();
        for (index, byte) in value.iter().enumerate() {
            if index != 0 {
                out.push(' ');
            }
            out.push_str(digits.format(*byte));
        }
        out.push(']');
        out
    }

    fn float_list<T: Copy + Into<f64>>(values: &[T], bit_size: u32) -> String {
        let mut out = Vec::with_capacity(values.len() * 2 + 2);
        out.push(b'[');
        append_floats(&mut out, values, bit_size, b' ');
        out.push(b']');
        String::from_utf8(out).expect("formatted floats are ASCII")
    }

    fn diagnostic_text(value: &[u8]) -> Cow<'_, str> {
        match simdutf8::basic::from_utf8(value) {
            Ok(text) => Cow::Borrowed(text),
            Err(_) => String::from_utf8_lossy(value),
        }
    }

    match argument {
        SqlArg::Null => "<nil>".to_owned(),
        SqlArg::Bytes(None) => "[]".to_owned(),
        SqlArg::Signed(value) => value.to_string(),
        SqlArg::Unsigned(value) => value.to_string(),
        SqlArg::Float32(value) => format_go_float32(*value),
        SqlArg::Float64(value) => format_go_float64(*value),
        SqlArg::Bool(value) => value.to_string(),
        // Go's `time.Time.String`; these arguments carry no zone, which is
        // exactly the zero offset Go's UTC times print.
        SqlArg::Time(None) => "0001-01-01 00:00:00 +0000 UTC".to_owned(),
        SqlArg::Time(Some(value)) => format!("{} +0000 UTC", value.format("%Y-%m-%d %H:%M:%S%.f")),
        SqlArg::Bytes(Some(value)) => byte_list(value),
        // With Go 1.27's default JSON implementation, RawMessage's String
        // method supplies the JSON text to fmt. Display requires UTF-8.
        SqlArg::RawJson(value) | SqlArg::String(value) => diagnostic_text(value).into_owned(),
        SqlArg::Strings(values) => {
            let joined;
            let bytes = match *values {
                [only] => *only,
                _ => {
                    joined = values.join(&b' ');
                    &joined
                }
            };
            // The ASCII separator keeps malformed sequences in adjacent
            // elements independent when projecting Go bytes into Display.
            let text = diagnostic_text(bytes);
            let mut out = String::with_capacity(text.len() + 2);
            out.push('[');
            out.push_str(&text);
            out.push(']');
            out
        }
        SqlArg::Float32s(values) => float_list(values, 32),
        SqlArg::Float64s(values) => float_list(values, 64),
        SqlArg::Unsupported(value) => (*value).to_owned(),
    }
}

fn append_string_argument(buffer: &mut Vec<u8>, value: &[u8]) {
    buffer.push(b'\'');
    escape_bytes_backslash(buffer, value);
    buffer.push(b'\'');
}

fn append_identifier(buffer: &mut Vec<u8>, mut identifier: &[u8]) {
    buffer.reserve(identifier.len() + 2);
    buffer.push(b'`');
    while let Some(tick) = memchr(b'`', identifier) {
        buffer.extend_from_slice(&identifier[..=tick]);
        buffer.push(b'`');
        identifier = &identifier[tick + 1..];

        // Process nearby escapes in one bounded pass. When escapes are far
        // apart, let the next search find another literal slice to copy.
        if memchr(b'`', &identifier[..identifier.len().min(32)]).is_none() {
            continue;
        }
        let end = identifier.len().min(256);
        for &byte in &identifier[..end] {
            buffer.push(byte);
            if byte == b'`' {
                buffer.push(byte);
            }
        }
        identifier = &identifier[end..];
    }
    buffer.extend_from_slice(identifier);
    buffer.push(b'`');
}

/// How a byte-slice argument is spelled. Go writes the bytes raw inside a
/// `_binary'...'` literal; a caller whose SQL must be UTF-8 text spells the
/// same value as `_binary X'...'`, which stores the same bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BytesForm {
    Raw,
    Hex,
}

fn append_argument(
    buffer: &mut Vec<u8>,
    argument: &SqlArg<'_>,
    bytes_form: BytesForm,
    position: usize,
) -> Result<(), EscapeError> {
    match argument {
        SqlArg::Null => buffer.extend_from_slice(b"NULL"),
        SqlArg::Signed(value) => {
            buffer.extend_from_slice(itoa::Buffer::new().format(*value).as_bytes())
        }
        SqlArg::Unsigned(value) => {
            buffer.extend_from_slice(itoa::Buffer::new().format(*value).as_bytes())
        }
        SqlArg::Float32(value) => append_float(buffer, f64::from(*value), b'g', -1, 32),
        SqlArg::Float64(value) => append_float(buffer, *value, b'g', -1, 64),
        SqlArg::Bool(value) => buffer.push(if *value { b'1' } else { b'0' }),
        SqlArg::Time(value) => append_time(buffer, *value),
        SqlArg::RawJson(value) => {
            buffer.push(b'\'');
            escape_bytes_backslash(buffer, value);
            buffer.push(b'\'');
        }
        SqlArg::Bytes(None) => buffer.extend_from_slice(b"NULL"),
        SqlArg::Bytes(Some(value)) if bytes_form == BytesForm::Hex => {
            buffer.reserve((value.len() * 2).saturating_add(b"_binary X''".len()));
            buffer.extend_from_slice(b"_binary X'");
            go_hex::append_uppercase(buffer, value);
            buffer.push(b'\'');
        }
        SqlArg::Bytes(Some(value)) => {
            buffer.extend_from_slice(b"_binary'");
            escape_bytes_backslash(buffer, value);
            buffer.push(b'\'');
        }
        SqlArg::String(value) => append_string_argument(buffer, value),
        SqlArg::Strings(values) => {
            buffer.reserve(values.len() * 3);
            for (index, value) in values.iter().enumerate() {
                if index != 0 {
                    buffer.push(b',');
                }
                append_string_argument(buffer, value);
            }
        }
        SqlArg::Float32s(values) => append_floats(buffer, values, 32, b','),
        SqlArg::Float64s(values) => append_floats(buffer, values, 64, b','),
        SqlArg::Unsupported(value) => {
            return Err(EscapeError::UnsupportedArgument {
                position,
                value: (*value).to_owned(),
            });
        }
    }
    Ok(())
}

fn escape_sql_impl(
    sql: impl AsRef<[u8]>,
    arguments: &[SqlArg<'_>],
    bytes_form: BytesForm,
) -> Result<Vec<u8>, EscapeError> {
    let bytes = sql.as_ref();
    // Leave room for the rendered value in short templates.
    let capacity = if arguments.is_empty() {
        bytes.len()
    } else {
        bytes.len().max(32)
    };
    let mut buffer = Vec::with_capacity(capacity);
    let mut argument_position = 0;
    let mut index = 0;
    while index < bytes.len() {
        let marker = if bytes[index] == b'%' {
            index
        } else if let Some(offset) = memchr(b'%', &bytes[index + 1..]) {
            index + 1 + offset
        } else {
            break;
        };
        let specifier = bytes.get(marker + 1).copied().unwrap_or_default();
        // An escaped or unrecognized percent is already part of the literal.
        if !matches!(specifier, b'n' | b'?') {
            buffer.extend_from_slice(&bytes[index..=marker]);
            index = marker + 1 + usize::from(specifier == b'%');
            continue;
        }
        match &bytes[index..marker] {
            [] => {}
            [byte] => buffer.push(*byte),
            literal => buffer.extend_from_slice(literal),
        }
        let argument = arguments.get(argument_position).ok_or(EscapeError::MissingArgument {
            position: argument_position + 1,
            supplied: arguments.len(),
        })?;
        argument_position += 1;
        if specifier == b'n' {
            let SqlArg::String(identifier) = argument else {
                return Err(EscapeError::IdentifierType(go_value_string(argument)));
            };
            append_identifier(&mut buffer, identifier);
        } else {
            append_argument(&mut buffer, argument, bytes_form, argument_position)?;
        }
        index = marker + 2;
    }
    buffer.extend_from_slice(&bytes[index..]);
    Ok(buffer)
}

/// Escapes arguments into SQL using `%?`, `%n`, and `%%`.
pub fn escape_sql(sql: impl AsRef<[u8]>, arguments: &[SqlArg<'_>]) -> Result<Vec<u8>, EscapeError> {
    escape_sql_impl(sql, arguments, BytesForm::Raw)
}

/// Escapes SQL and panics on a statically avoidable argument error.
///
/// # Panics
///
/// Panics when [`escape_sql`] returns an error.
pub fn must_escape_sql(sql: impl AsRef<[u8]>, arguments: &[SqlArg<'_>]) -> Vec<u8> {
    escape_sql(sql, arguments).unwrap_or_else(|error| panic!("{error}"))
}

/// [`escape_sql`] for SQL that this tier's parser will read: the statement
/// text [`must_escape_sql_text`] spells, a byte-slice argument as
/// `_binary X'...'`.
pub fn escape_sql_text(
    sql: impl AsRef<[u8]>,
    arguments: &[SqlArg<'_>],
) -> Result<String, EscapeError> {
    let buffer = escape_sql_impl(sql, arguments, BytesForm::Hex)?;
    Ok(String::from_utf8(buffer)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()))
}

/// [`must_escape_sql`] for SQL that this tier's parser will read, which takes
/// UTF-8 text where Go's takes bytes: a byte-slice argument is spelled
/// `_binary X'...'` instead of raw bytes in `_binary'...'`. Both store the
/// same bytes into a BLOB column, which is what Go's internal SQL writes
/// byte slices into.
///
/// # Panics
///
/// Panics when [`escape_sql`] would return an error.
pub fn must_escape_sql_text(sql: impl AsRef<[u8]>, arguments: &[SqlArg<'_>]) -> String {
    escape_sql_text(sql, arguments).unwrap_or_else(|error| panic!("{error}"))
}

/// Writes one escaped SQL byte string with one call to the destination.
pub fn format_sql(
    writer: &mut impl Write,
    sql: impl AsRef<[u8]>,
    arguments: &[SqlArg<'_>],
) -> Result<(), EscapeError> {
    let buffer = escape_sql_impl(sql, arguments, BytesForm::Raw)?;
    writer.write(&buffer).map_err(EscapeError::Write)?;
    Ok(())
}

/// Formats SQL and panics on an argument or writer error.
///
/// # Panics
///
/// Panics when [`format_sql`] returns an error.
pub fn must_format_sql(writer: &mut impl Write, sql: impl AsRef<[u8]>, arguments: &[SqlArg<'_>]) {
    format_sql(writer, sql, arguments).unwrap_or_else(|error| panic!("{error}"));
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn time_literals_keep_microsecond_precision_and_extended_years() {
        let time = NaiveDate::from_ymd_opt(0, 2, 29)
            .unwrap()
            .and_hms_nano_opt(1, 2, 3, 120_009_999)
            .unwrap();
        let extended = NaiveDate::from_ymd_opt(10000, 1, 1)
            .unwrap()
            .and_hms_nano_opt(0, 0, 0, 100_000_001)
            .unwrap();
        let tiny_fraction = NaiveDate::from_ymd_opt(9999, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 999)
            .unwrap();
        assert_eq!(
            escape_sql(
                "%?, %?, %?",
                &[
                    SqlArg::Time(Some(time)),
                    SqlArg::Time(Some(extended)),
                    SqlArg::Time(Some(tiny_fraction)),
                ],
            )
            .unwrap(),
            b"'0000-02-29 01:02:03.120009', '10000-01-01 00:00:00.1', '9999-12-31 23:59:59'"
        );
    }

    /// The internal executors take statement text: a byte argument (a
    /// gzipped statistics block) stays a binary literal, and the text stays
    /// UTF-8.
    #[test]
    fn escape_sql_text_spells_bytes_as_a_binary_hex_literal() {
        let text = escape_sql_text(
            "insert into t values (%?, %?)",
            &[
                SqlArg::bytes(Some(&[0x1f, 0x8b, 0xff])),
                SqlArg::from("a'b"),
            ],
        )
        .unwrap();
        assert_eq!(text, "insert into t values (_binary X'1F8BFF', 'a\\'b')");
        assert!(escape_sql_text("%?", &[]).is_err());
    }

    #[test]
    fn sql_text_replaces_invalid_utf8_and_raw_sql_keeps_it() {
        let args = [SqlArg::string(b"x\xf0\x9f y")];
        let sql = b"SELECT \xff, %? %%";
        assert_eq!(
            escape_sql(sql, &args).unwrap(),
            b"SELECT \xff, 'x\xf0\x9f y' %"
        );
        assert_eq!(escape_sql_text(sql, &args).unwrap(), "SELECT �, 'x� y' %");
        assert_eq!(must_escape_sql_text(sql, &args), "SELECT �, 'x� y' %");
    }

    #[test]
    fn string_list_keeps_literal_bytes_across_escape_runs() {
        let mut value = vec![0xff; 127];
        value.extend_from_slice(&[b'\n'; 1025]);
        value.extend_from_slice(&[b'\t'; 129]);
        value.push(0x1a);

        let mut expected = b"values ('','".to_vec();
        expected.extend_from_slice(&[0xff; 127]);
        expected.extend_from_slice(&b"\\n".repeat(1025));
        expected.extend_from_slice(&[b'\t'; 129]);
        expected.extend_from_slice(b"\\Z','')");
        let list = [b"".as_slice(), &value, b""];
        assert_eq!(escape_sql("values (%?)", &[SqlArg::Strings(&list)]).unwrap(), expected);
    }

    #[test]
    fn identifier_errors_format_typed_slices_like_go() {
        for (arg, want) in [
            (SqlArg::Null, "<nil>"),
            (SqlArg::bytes(None), "[]"),
            (SqlArg::bytes(Some(&[])), "[]"),
            (SqlArg::bytes(Some(&[0, 9, 10, 255])), "[0 9 10 255]"),
            (SqlArg::Strings(&[]), "[]"),
            (SqlArg::Strings(&[b"", b""]), "[ ]"),
            (SqlArg::Strings(&[b"a\xe2\x82", b"\xacb"]), "[a� �b]"),
            (SqlArg::Float32s(&[-0.0, f32::INFINITY]), "[-0 +Inf]"),
            (SqlArg::Float64s(&[f64::NAN, f64::NEG_INFINITY]), "[NaN -Inf]"),
            (SqlArg::raw_json(b""), ""),
            (SqlArg::raw_json(br#"{"n":1}"#), r#"{"n":1}"#),
        ] {
            let err = escape_sql("%n", &[arg]).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("expect a string identifier, got {want}")
            );
        }
    }

    #[test]
    fn TestReserveBuffer() {
        let mut result0 = Vec::new();
        reserve_buffer(&mut result0, 0);
        assert_eq!(result0.len(), 0);

        let mut result1 = result0;
        reserve_buffer(&mut result1, 3);
        assert_eq!(result1.len(), 3);
        result1[1] = 3;

        let mut result2 = result1.clone();
        reserve_buffer(&mut result2, 9);
        assert_eq!(result2.len(), 12);
        assert_eq!(result2.capacity(), 15);
        assert_eq!(&result2[..3], result1.as_slice());
    }

    #[test]
    fn TestEscapeBackslash() {
        let tests: &[(&str, &[u8], &[u8])] = &[
            ("normal", b"hello", b"hello"),
            ("0", b"he\0lo", b"he\\0lo"),
            ("break line", b"he\nlo", b"he\\nlo"),
            ("carry", b"he\rlo", b"he\\rlo"),
            ("substitute", b"he\x1alo", b"he\\Zlo"),
            ("single quote", b"he'lo", b"he\\'lo"),
            ("double quote", b"he\"lo", b"he\\\"lo"),
            ("back slash", b"he\\lo", b"he\\\\lo"),
            ("double escape", b"he\0lo\"", b"he\\0lo\\\""),
            ("chinese", "中文?".as_bytes(), "中文?".as_bytes()),
        ];
        for (name, input, expected) in tests {
            let mut bytes = Vec::new();
            escape_bytes_backslash(&mut bytes, input);
            assert_eq!(bytes, *expected, "{name}");
            assert_eq!(escape_string(input), *expected, "{name}");
        }
    }

    struct EscapeCase<'a> {
        name: &'a str,
        input: &'a str,
        expected: Option<&'a [u8]>,
        error_prefix: Option<&'a str>,
        arguments: Vec<SqlArg<'a>>,
    }

    #[test]
    fn TestEscapeSQL() {
        let time1 = NaiveDate::from_ymd_opt(2019, 1, 1)
            .expect("date")
            .and_hms_opt(0, 0, 0)
            .expect("time");
        let time2 = NaiveDate::from_ymd_opt(2018, 1, 23)
            .expect("date")
            .and_hms_opt(4, 3, 5)
            .expect("time");
        let time3 = NaiveDate::from_ymd_opt(1970, 1, 1)
            .expect("date")
            .and_hms_nano_opt(0, 0, 0, 888_888_888)
            .expect("time");
        let strings: [&[u8]; 2] = [b"33", b"44"];
        let float32s = [33.1_f32, 0.44];
        let float64s = [55.2_f64, 0.66];
        let cases = vec![
            EscapeCase {
                name: "normal 1",
                input: "select * from 1",
                expected: Some(b"select * from 1"),
                error_prefix: None,
                arguments: vec![],
            },
            EscapeCase {
                name: "normal 2",
                input: "WHERE source != 'builtin'",
                expected: Some(b"WHERE source != 'builtin'"),
                error_prefix: None,
                arguments: vec![],
            },
            EscapeCase {
                name: "discard extra arguments",
                input: "select * from 1",
                expected: Some(b"select * from 1"),
                error_prefix: None,
                arguments: vec![4_i64.into(), 5_i64.into(), "rt".into()],
            },
            EscapeCase {
                name: "%? missing arguments",
                input: "select %? from %?",
                expected: None,
                error_prefix: Some("missing arguments"),
                arguments: vec![4_i64.into()],
            },
            EscapeCase {
                name: "nil",
                input: "select %?",
                expected: Some(b"select NULL"),
                error_prefix: None,
                arguments: vec![SqlArg::Null],
            },
            EscapeCase {
                name: "int",
                input: "select %?",
                expected: Some(b"select 3"),
                error_prefix: None,
                arguments: vec![3_isize.into()],
            },
            EscapeCase {
                name: "int8",
                input: "select %?",
                expected: Some(b"select 4"),
                error_prefix: None,
                arguments: vec![4_i8.into()],
            },
            EscapeCase {
                name: "int16",
                input: "select %?",
                expected: Some(b"select 5"),
                error_prefix: None,
                arguments: vec![5_i16.into()],
            },
            EscapeCase {
                name: "int32",
                input: "select %?",
                expected: Some(b"select 6"),
                error_prefix: None,
                arguments: vec![6_i32.into()],
            },
            EscapeCase {
                name: "int64",
                input: "select %?",
                expected: Some(b"select 7"),
                error_prefix: None,
                arguments: vec![7_i64.into()],
            },
            EscapeCase {
                name: "uint",
                input: "select %?",
                expected: Some(b"select 8"),
                error_prefix: None,
                arguments: vec![8_usize.into()],
            },
            EscapeCase {
                name: "uint8",
                input: "select %?",
                expected: Some(b"select 9"),
                error_prefix: None,
                arguments: vec![9_u8.into()],
            },
            EscapeCase {
                name: "uint16",
                input: "select %?",
                expected: Some(b"select 10"),
                error_prefix: None,
                arguments: vec![10_u16.into()],
            },
            EscapeCase {
                name: "uint32",
                input: "select %?",
                expected: Some(b"select 11"),
                error_prefix: None,
                arguments: vec![11_u32.into()],
            },
            EscapeCase {
                name: "uint64",
                input: "select %?",
                expected: Some(b"select 12"),
                error_prefix: None,
                arguments: vec![12_u64.into()],
            },
            EscapeCase {
                name: "float32",
                input: "select %?",
                expected: Some(b"select 0.13"),
                error_prefix: None,
                arguments: vec![0.13_f32.into()],
            },
            EscapeCase {
                name: "float64",
                input: "select %?",
                expected: Some(b"select 0.14"),
                error_prefix: None,
                arguments: vec![0.14_f64.into()],
            },
            EscapeCase {
                name: "bool on",
                input: "select %?",
                expected: Some(b"select 1"),
                error_prefix: None,
                arguments: vec![true.into()],
            },
            EscapeCase {
                name: "bool off",
                input: "select %?",
                expected: Some(b"select 0"),
                error_prefix: None,
                arguments: vec![false.into()],
            },
            EscapeCase {
                name: "time 0",
                input: "select %?",
                expected: Some(b"select '0000-00-00'"),
                error_prefix: None,
                arguments: vec![SqlArg::Time(None)],
            },
            EscapeCase {
                name: "time 1",
                input: "select %?",
                expected: Some(b"select '2019-01-01 00:00:00'"),
                error_prefix: None,
                arguments: vec![SqlArg::Time(Some(time1))],
            },
            EscapeCase {
                name: "time 2",
                input: "select %?",
                expected: Some(b"select '2018-01-23 04:03:05'"),
                error_prefix: None,
                arguments: vec![SqlArg::Time(Some(time2))],
            },
            EscapeCase {
                name: "time 3",
                input: "select %?",
                expected: Some(b"select '1970-01-01 00:00:00.888888'"),
                error_prefix: None,
                arguments: vec![SqlArg::Time(Some(time3))],
            },
            EscapeCase {
                name: "empty byte slice1",
                input: "select %?",
                expected: Some(b"select NULL"),
                error_prefix: None,
                arguments: vec![SqlArg::bytes(None)],
            },
            EscapeCase {
                name: "empty byte slice2",
                input: "select %?",
                expected: Some(b"select _binary''"),
                error_prefix: None,
                arguments: vec![SqlArg::bytes(Some(b""))],
            },
            EscapeCase {
                name: "byte slice",
                input: "select %?",
                expected: Some(b"select _binary'\x02\x03'"),
                error_prefix: None,
                arguments: vec![SqlArg::bytes(Some(&[2, 3]))],
            },
            EscapeCase {
                name: "string",
                input: "select %?",
                expected: Some(b"select '33'"),
                error_prefix: None,
                arguments: vec!["33".into()],
            },
            EscapeCase {
                name: "string slice",
                input: "select %?",
                expected: Some(b"select '33','44'"),
                error_prefix: None,
                arguments: vec![SqlArg::Strings(&strings)],
            },
            EscapeCase {
                name: "raw json",
                input: "select %?",
                expected: Some(b"select '{\\\"h\\\": \\\"hello\\\"}'"),
                error_prefix: None,
                arguments: vec![SqlArg::raw_json(br#"{"h": "hello"}"#)],
            },
            EscapeCase {
                name: "unsupported args",
                input: "select %?",
                expected: None,
                error_prefix: Some("unsupported 1-th argument"),
                arguments: vec![SqlArg::Unsupported("channel")],
            },
            EscapeCase {
                name: "unsupported arg after identifier and escaped percent",
                input: "select %n, %%?, %?",
                expected: None,
                error_prefix: Some("unsupported 2-th argument"),
                arguments: vec!["column".into(), SqlArg::Unsupported("channel")],
            },
            EscapeCase {
                name: "mixed arguments",
                input: "select %?, %?, %?",
                expected: Some(b"select '33', 44, '0000-00-00'"),
                error_prefix: None,
                arguments: vec!["33".into(), 44_i64.into(), SqlArg::Time(None)],
            },
            EscapeCase {
                name: "simple injection",
                input: "select %?",
                expected: Some(b"select '0; drop database'"),
                error_prefix: None,
                arguments: vec!["0; drop database".into()],
            },
            EscapeCase {
                name: "identifier, wrong arg",
                input: "use %n",
                expected: None,
                error_prefix: Some("expect a string identifier"),
                arguments: vec![3_i64.into()],
            },
            EscapeCase {
                name: "identifier",
                input: "use %n",
                expected: Some(b"use `table```"),
                error_prefix: None,
                arguments: vec!["table`".into()],
            },
            EscapeCase {
                name: "%n missing arguments",
                input: "use %n",
                expected: None,
                error_prefix: Some("missing arguments"),
                arguments: vec![],
            },
            EscapeCase {
                name: "% escape",
                input: "select * from t where val = '%%?'",
                expected: Some(b"select * from t where val = '%?'"),
                error_prefix: None,
                arguments: vec![],
            },
            EscapeCase {
                name: "unknown specifier",
                input: "%v",
                expected: Some(b"%v"),
                error_prefix: None,
                arguments: vec![],
            },
            EscapeCase {
                name: "truncated specifier",
                input: "rv %",
                expected: Some(b"rv %"),
                error_prefix: None,
                arguments: vec![],
            },
            EscapeCase {
                name: "float32 slice",
                input: "select %?",
                expected: Some(b"select 33.1,0.44"),
                error_prefix: None,
                arguments: vec![SqlArg::Float32s(&float32s)],
            },
            EscapeCase {
                name: "float64 slice",
                input: "select %?",
                expected: Some(b"select 55.2,0.66"),
                error_prefix: None,
                arguments: vec![SqlArg::Float64s(&float64s)],
            },
            EscapeCase {
                name: "myInt",
                input: "select %?",
                expected: Some(b"select 3"),
                error_prefix: None,
                arguments: vec![SqlArg::Signed(3)],
            },
            EscapeCase {
                name: "myStr",
                input: "select %?",
                expected: Some(b"select '3'"),
                error_prefix: None,
                arguments: vec![SqlArg::string(b"3")],
            },
        ];

        for case in cases {
            let direct = escape_sql_impl(case.input, &case.arguments, BytesForm::Raw);
            let public = escape_sql(case.input, &case.arguments);
            let mut writer = Vec::new();
            let formatted = format_sql(&mut writer, case.input, &case.arguments);
            if let Some(expected) = case.expected {
                assert_eq!(direct.expect(case.name), expected, "{}", case.name);
                assert_eq!(public.expect(case.name), expected, "{}", case.name);
                formatted.expect(case.name);
                assert_eq!(writer, expected, "{}", case.name);
            } else {
                let prefix = case.error_prefix.expect("error prefix");
                assert!(
                    direct.unwrap_err().to_string().starts_with(prefix),
                    "{}",
                    case.name
                );
                assert!(
                    public.unwrap_err().to_string().starts_with(prefix),
                    "{}",
                    case.name
                );
                assert!(
                    formatted.unwrap_err().to_string().starts_with(prefix),
                    "{}",
                    case.name
                );
            }
        }
    }

    #[test]
    fn TestMustUtils() {
        fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
            panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    panic
                        .downcast_ref::<&str>()
                        .map(|value| (*value).to_owned())
                })
                .expect("panic message")
        }

        let message = panic_message(
            std::panic::catch_unwind(|| must_escape_sql("%?", &[]))
                .expect_err("must escape must panic"),
        );
        assert_eq!(
            message,
            "missing arguments, need 1-th arg, but only got 0 args"
        );

        let mut output = Vec::new();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            must_format_sql(&mut output, "%?", &[]);
        }));
        assert_eq!(
            panic_message(panic.expect_err("must format must panic")),
            "missing arguments, need 1-th arg, but only got 0 args"
        );
        must_format_sql(&mut output, "t", &[]);
        assert_eq!(must_escape_sql("tt", &[]), b"tt");
    }

    /// Go's `time.Time` case: the zero instant in any zone is `0000-00-00`,
    /// another one reads its own zone's clock.
    #[test]
    fn a_time_argument_reads_its_own_zone_and_zero_is_the_zero_date() {
        use chrono::{DateTime, FixedOffset, TimeZone, Utc};
        let text = |arg: SqlArg<'_>| escape_sql_text("%?", &[arg]).unwrap();
        let zero = DateTime::<Utc>::from_naive_utc_and_offset(
            chrono::NaiveDate::from_ymd_opt(1, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap(),
            Utc,
        );
        let east = FixedOffset::east_opt(8 * 3600).unwrap();
        assert_eq!(text(zero.into()), "'0000-00-00'");
        assert_eq!(text(zero.with_timezone(&east).into()), "'0000-00-00'");
        let time = Utc.with_ymd_and_hms(2026, 11, 5, 20, 2, 3).unwrap();
        assert_eq!(text(time.into()), "'2026-11-05 20:02:03'");
        assert_eq!(text(time.with_timezone(&east).into()), "'2026-11-06 04:02:03'");
    }

    #[test]
    fn TestEscapeString() {
        for (input, expected) in [
            ("testData", "testData"),
            ("it's all good", "it\\'s all good"),
            ("+ -><()~*:\"\"&|", "+ -><()~*:\\\"\\\"&|"),
        ] {
            assert_eq!(escape_string(input), expected.as_bytes());
        }
    }
}

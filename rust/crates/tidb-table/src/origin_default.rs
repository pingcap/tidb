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

//! Go `table.GetColOriginDefaultValue` and the literal DEFAULT of a stored
//! column: the value a stored `ColumnInfo`'s default materialises to.

#[allow(unused_imports)]
use tidb_datatype::{new_collation_enabled, parse_enum, parse_set_name, Datum, FieldType, FieldTypeCode, SessionTimeZone, Time};
use tidb_goruntime::GoString;
use tidb_datatype::RuntimeCollator;
use tidb_model::{GoAny, GoAnyView};
use tidb_model::column::ColumnInfo;
use tidb_terror::MysqlError;

/// Go `ast.CurrentTimestamp`, as a column default stores it.
pub const CURRENT_TIMESTAMP: &str = "CURRENT_TIMESTAMP";

/// A row-encoding error carrying `detail`.
pub fn encode_error(detail: impl Into<String>) -> RowEncodeError {
    RowEncodeError(detail.into())
}

/// The datum one column's declared `DEFAULT` materialises to when the caller
/// has no statement clock to evaluate a functional default against.
///
/// [`declared_default`] answers `CURRENT_TIMESTAMP` with the caller's `now`,
/// which is right for a writer materialising one row at one instant and wrong
/// for a *catalog loader*, which would freeze that instant into every future
/// row. This one therefore refuses every non-literal default -- an expression
/// default, and `CURRENT_TIMESTAMP` -- so a loader can admit exactly the
/// columns whose DEFAULT it can carry across verbatim and refuse the rest by
/// name instead of silently dropping it.
pub fn literal_default(column: &ColumnInfo, table: &str) -> Result<Datum, RowEncodeError> {
    if column.default_is_expr {
        return Err(unmaterialisable(column, table));
    }
    let declared = column.get_default_value();
    if let Some(GoAnyView::String(bytes)) = declared.view() {
        if is_time_column(column)
            && bytes
                .as_bytes()
                .eq_ignore_ascii_case(CURRENT_TIMESTAMP.as_bytes())
        {
            return Err(unmaterialisable(column, table));
        }
    }
    materialise(column, &declared, table, None)
}

/// Go `GetColOriginDefaultValueWithoutStrictSQLMode`: what a read gives a
/// column the stored row has no entry for, which is every row written before
/// an `ALTER TABLE ... ADD COLUMN`. `ctx` is the statement's: a TIMESTAMP is in
/// its zone, and `CURRENT_DATE`, which the DDL stores as that word, is its day.
///
/// # Errors
/// The stored default is no value of the column.
pub fn get_col_origin_default_value_without_strict_sql_mode(
    ctx: &dyn tidb_exprctx::Columns,
    column: &ColumnInfo,
    table: &str,
) -> Result<Datum, MysqlError> {
    let default = column.get_origin_default_value();
    let text = match default.view() {
        Some(GoAnyView::String(text)) => Some(text.as_bytes()),
        _ => None,
    };
    if let Some(value) = text.and_then(|text| clock_word_default(ctx, column, text)) {
        return value;
    }
    let mut value = origin_default(column, table)?;
    // Go `getColDefaultValue`: a TIMESTAMP's stored literal is in UTC -- the
    // system zone before ColumnInfoVersion1.
    if let (FieldTypeCode::Timestamp, Some(text), Datum::Time(time)) = (column.get_type(), text, &mut value) {
        if text != b"0000-00-00 00:00:00" && !time.is_zero() {
            let source = if column.version >= tidb_model::column::COLUMN_INFO_VERSION1 {
                SessionTimeZone::utc()
            } else {
                tidb_timeutil::system_location().into()
            };
            time.convert_time_zone(&source, &ctx.time_zone()).map_err(|error| error.to_string())?;
        }
    }
    Ok(value)
}

/// Go `GetTimeValue` of a clock word stored as `column`'s default, `None` for
/// any other text and for a column that holds no date.
pub(crate) fn clock_word_default(
    ctx: &dyn tidb_exprctx::Columns,
    column: &ColumnInfo,
    text: &[u8],
) -> Option<Result<Datum, MysqlError>> {
    let kind = match column.get_type() {
        FieldTypeCode::Date | FieldTypeCode::NewDate => tidb_datatype::TimeType::Date,
        FieldTypeCode::Datetime => tidb_datatype::TimeType::DateTime,
        FieldTypeCode::Timestamp => tidb_datatype::TimeType::Timestamp,
        _ => return None,
    };
    if !tidb_expr::is_clock_word(text) {
        return None;
    }
    let zone = ctx.time_zone();
    // Go `GetStmtTimestamp` reads the wall clock when nothing set it.
    let clock = ctx.now().unwrap_or_else(|| tidb_tblctx::resolve_statement_clock(None, &zone));
    let fsp = i64::from(column.field_type.decimal());
    Some(
        tidb_expr::clock_word_value(text, Some(clock), &zone, kind, fsp)
            .map(Datum::new_time)
            .map_err(|_| get_default_failed(column)),
    )
}

/// A column's literal `OriginDefaultValue` cast to its type, times as stored.
/// [`get_col_origin_default_value_without_strict_sql_mode`] is what a read
/// takes.
///
/// A nil interface is Go's nil `OriginDefaultValue`, whose read *is* NULL
/// (`pkg/table/column.go`'s `getColDefaultValueFromNil`).
///
/// # Errors
/// The stored default is no value of the column, or a clock word.
pub fn origin_default(column: &ColumnInfo, table: &str) -> Result<Datum, MysqlError> {
    let default = column.get_origin_default_value();
    let datum = materialise(column, &default, table, None).map_err(|error| MysqlError::unknown(error.0))?;
    // Go `GetColOriginDefaultValueWithoutStrictSQLMode` -> `getColDefaultValue`
    // casts the stored text to the column's type (`CastColumnValue`,
    // non-strict; a time type through `GetTimeValue`), for EVERY type: a
    // region fills a DATE column with a date, a JSON column with a binary
    // document and an ENUM column with a member -- never with the bytes of
    // their printed form, which no reader of that column can hold.
    if datum.is_null() {
        return Ok(datum);
    }
    // Without strict SQL mode a zero-in or invalid date is kept, not refused:
    // `ADD COLUMN v DATE DEFAULT '2024-00-01'` under sql_mode '' reads back as
    // written even from a strict session.
    let flags = tidb_datatype::ConversionFlags::from_bits(
        tidb_datatype::ConversionFlags::IGNORE_TRUNCATE_ERR
            | tidb_datatype::ConversionFlags::ALLOW_NEGATIVE_TO_UNSIGNED
            | tidb_datatype::ConversionFlags::IGNORE_ZERO_DATE_ERR
            | tidb_datatype::ConversionFlags::IGNORE_ZERO_IN_DATE_ERR
            | tidb_datatype::ConversionFlags::IGNORE_INVALID_DATE_ERR,
    );
    let converted = datum.convert_to_in_context(
        &column.field_type,
        &tidb_datatype::ConversionContext::new(
            flags,
            tidb_datatype::ConversionLocation::UTC,
            &tidb_context::IGNORE_CONVERSION_WARNINGS,
        ),
        tidb_datatype::SessionTimeZone::utc_ref(),
    );
    match converted {
        Ok(converted) if converted.error.is_none() => {
            Ok(crate::column::truncate_trailing_spaces(converted.value, &column.field_type))
        }
        // Go `errGetDefaultFailed`.
        _ if is_time_column(column) => Err(get_default_failed(column)),
        Ok(converted) => Err(MysqlError::from_terror(&converted.error.expect("matched above"))),
        Err(error) => Err(MysqlError::unknown(error.to_string())),
    }
}

/// Go `errGetDefaultFailed` (8038): a stored default that is no value of its
/// time column.
#[must_use]
pub fn get_default_failed(column: &ColumnInfo) -> MysqlError {
    get_default_failed_named(column.name.original())
}

pub(crate) fn get_default_failed_named(name: &str) -> MysqlError {
    MysqlError::from_terror(&crate::table_errors::ERR_GET_DEFAULT_FAILED.gen_with_stack_by_args(&[name.into()]))
}

/// The stored default as it is, for a column that cannot hold it. The table
/// still loads, as in Go; the cast fails when a row needs the value.
#[must_use]
pub fn stored_default(default: &GoAny) -> Datum {
    match default.view() {
        Some(GoAnyView::String(bytes)) => stored_text(bytes.as_bytes()),
        _ => Datum::Null,
    }
}

/// Go `types.NewDatum` sets a dynamic string with
/// `mysql.DefaultCollationName`: it is UTF-8 text, so a later cast into a GBK
/// column validates it rather than decoding it as GBK.
fn stored_text(bytes: &[u8]) -> Datum {
    Datum::new_collation_string_datum(bytes.to_vec(), tidb_charset::Collation::Utf8Mb4Bin)
}

/// Go `getColDefaultValue` evaluates the clock words through `GetTimeValue`
/// for these types alone; any other column's `CURRENT_TIMESTAMP` default is
/// that text, cast like every other literal.
pub fn is_time_column(column: &ColumnInfo) -> bool {
    is_time_type(column.get_type())
}

pub(crate) fn is_time_type(code: FieldTypeCode) -> bool {
    matches!(code, FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp)
}

/// The error for a default of `column` this path cannot materialise.
pub fn unmaterialisable(column: &ColumnInfo, table: &str) -> RowEncodeError {
    encode_error(format!(
        "{table}.{} declares a default this path cannot materialise",
        column.name.original()
    ))
}

/// The shared literal-to-datum rule. `current_timestamp` is `Some` only for a
/// declared default, the one kind that may still spell `CURRENT_TIMESTAMP`.
pub fn materialise(
    column: &ColumnInfo,
    declared: &GoAny,
    table: &str,
    current_timestamp: Option<Time>,
) -> Result<Datum, RowEncodeError> {
    let refuse = || unmaterialisable(column, table);
    // A `TIMESTAMP DEFAULT CURRENT_TIMESTAMP` column stores that very word as
    // its default: an `INSERT` evaluates it, so a writer that stores the word
    // instead writes a row TiDB rejects as an `Incorrect time value`.
    if let (Some(GoAnyView::String(bytes)), Some(now)) = (declared.view(), current_timestamp) {
        if is_time_column(column)
            && bytes
                .as_bytes()
                .eq_ignore_ascii_case(CURRENT_TIMESTAMP.as_bytes())
        {
            return Ok(Datum::new_time(now));
        }
    }
    let Some(default) = declared.view() else {
        // No declared default: an `INSERT` stores NULL, and the column is
        // nullable or the schema would not have parsed.
        return Ok(Datum::Null);
    };
    let datum = match default {
        GoAnyView::Int(value) => Datum::Int(value),
        GoAnyView::Uint(value) => Datum::UInt(value),
        GoAnyView::Bool(value) => Datum::Int(i64::from(value)),
        GoAnyView::Float(value) => Datum::Real(value),
        GoAnyView::String(bytes) => {
            let text = stored_text(bytes.as_bytes());
            // A numeric column's default is stored as its printed form, so it
            // has to be read back as a number before it is encoded as one.
            match column.get_type() {
                FieldTypeCode::Tiny
                | FieldTypeCode::Short
                | FieldTypeCode::Int24
                | FieldTypeCode::Long
                | FieldTypeCode::LongLong => {
                    // An unsigned default reads in the unsigned domain: a
                    // `BIGINT UNSIGNED DEFAULT '12818995484625953384'` is past
                    // `i64::MAX`. Text that is no integer is left to the
                    // column's cast, and so is every YEAR: the text `0` is
                    // the year 2000, the number 0 is 0000.
                    let printed = std::str::from_utf8(bytes.as_bytes()).unwrap_or_default().trim();
                    let unsigned = column.field_type.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED);
                    let number = if unsigned {
                        printed.parse().ok().map(Datum::UInt)
                    } else {
                        printed.parse().ok().map(Datum::Int)
                    };
                    number.unwrap_or(text)
                }
                _ => typed_value(&text, &column.field_type)?,
            }
        }
        // `types.NewDatum` accepts a dynamic `[]byte` without converting it
        // through text. Copy the visible Go slice bytes while retaining the
        // nil-interface/typed-nil distinction: a typed nil `[]byte` is an
        // empty byte datum, not SQL NULL.
        GoAnyView::Bytes(bytes) => Datum::Bytes(bytes.header().snapshot()),
        GoAnyView::Byte(_)
        | GoAnyView::DefinedString(_, _)
        | GoAnyView::Slice(_)
        | GoAnyView::Map(_)
        | GoAnyView::Pointer(_)
        | GoAnyView::Array(_)
        | GoAnyView::Struct(_)
        | GoAnyView::Custom => return Err(refuse()),
    };
    Ok(datum)
}

/// Why one row could not be encoded.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowEncodeError(pub String);

impl std::fmt::Display for RowEncodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for RowEncodeError {}

/// Re-types a value for the column it lands in.
///
/// Every value a caller states is spelled as text, because that is how Go's
/// own `INSERT` spells it; a column whose declared type is `ENUM` or `SET`
/// needs it as the member(s) it names, not as a string, or the row decodes as
/// the wrong type. Both carry the element's numeric position as well as its
/// name, and that number comes from the column's own declaration -- so a value
/// naming an element the column does not declare is refused rather than
/// written with an invented position.
pub fn typed_value(value: &Datum, field_type: &FieldType) -> Result<Datum, RowEncodeError> {
    let bytes = match value {
        Datum::Bytes(bytes) => bytes.as_slice(),
        Datum::String(_) => value.as_raw_bytes().expect("a string datum carries bytes"),
        _ => return Ok(value.clone()),
    };
    let code = field_type.code();
    if !matches!(code, FieldTypeCode::Enum | FieldTypeCode::Set) {
        return Ok(value.clone());
    }
    let diagnostic_name = GoString::from(bytes).to_utf8_lossy_go();
    if field_type.elems().is_empty() {
        return Err(RowEncodeError(format!(
            "a {code:?} column that declares no elements cannot store `{diagnostic_name}`"
        )));
    }
    // The stored spelling is the declared one, so name matching runs under the
    // column's own collation -- which is how Go's `ParseEnum`/`ParseSet` do it.
    let collator = field_type.runtime_collator();
    let datum_collation = field_type.collation();
    if code == FieldTypeCode::Enum {
        let member = field_type
            .with_elems_visible(|elements| parse_enum(elements, bytes, collator))
            .map_err(|error| RowEncodeError(error.to_string()))?;
        Ok(Datum::new_enum(member, datum_collation))
    } else {
        // Go stores a SET as the declaration-ordered bit mask plus the joined
        // names; `parse_set_name` computes both, and answers the empty set for
        // the empty string rather than treating it as an unknown element.
        let members = field_type
            .with_elems_visible(|elements| parse_set_name(elements, bytes, collator))
            .map_err(|error| RowEncodeError(error.to_string()))?;
        Ok(Datum::new_set(members, datum_collation))
    }
}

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

//! What a NULL written into a `NOT NULL` column DOES, and the value that
//! stands in for it when it is not an error.
//!
//! Mirrors Go `pkg/table/column.go`'s `CheckNotNull`, `HandleBadNull` and
//! `GetZeroValue`. The LEVEL those run at is the caller's: the executor
//! derives it per statement kind, as `pkg/executor/select.go` does
//! (`ResetContextOfStmt`'s `ast.InsertStmt` arm, `ResetUpdateStmtCtx`,
//! `ResetDeleteStmtCtx`), and hands it in as a [`NullLevel`].
//!
//! # The level is not "strict mode", and that is the whole subtlety
//!
//! A NOT NULL violation is an ERROR or a WARNING depending on the statement,
//! and the SQL mode is only one of the two inputs. Go:
//!
//! ```text
//! INSERT:  error  <=  (strict || the VALUES list has exactly one row) && !IGNORE
//! UPDATE:  error  <=  strict && !IGNORE
//! DELETE:  error  <=  strict && !IGNORE
//! ```
//!
//! The single-row INSERT clause is MySQL's own rule -- "for single-row
//! inserts, ignore non-strict mode", the reference manual's
//! `constraint-invalid-data` page -- and it is why the two statements below
//! disagree under `sql_mode = ''`. Captured from TiDB:
//!
//! | `sql_mode = ''` | TiDB |
//! | --- | --- |
//! | `INSERT INTO t VALUES (NULL)`, `t(a INT NOT NULL)` | 1048, nothing stored |
//! | `INSERT INTO t VALUES (NULL),(2)` | accepted, warning 1048, stores `0` then `2` |
//! | `UPDATE t SET a = NULL` | accepted, warning 1048 per row, stores `0` |
//! | `INSERT INTO t (b) VALUES (9)`, `a` NOT NULL with no default | accepted, warning 1364, stores `0` |
//!
//! Under the default strict mode all four are errors (1048, 1048, 1048,
//! 1364). Modelling this as "strict" alone would get the second and third
//! rows wrong in OPPOSITE directions, which is why the level is a parameter
//! of [`handle_bad_null`] rather than a read of the statement context.
//!
//! # The stand-in value is per TYPE, not `0`
//!
//! [`zero_value`] is Go `GetZeroValue`: the type's own zero, not an integer
//! cast into the column. Captured from TiDB with
//! `a VARCHAR(5), b DATE, c DECIMAL(6,2), d DOUBLE` all NOT NULL, updated to
//! NULL under `sql_mode = ''`: `''`, `0000-00-00`, `0.00`, `0`. The decimal
//! keeps the column's SCALE, so the zero is rounded to it rather than being
//! the bare integer zero.

use tidb_datatype::{BinaryJSON, BinaryJSONValue, BinaryLiteral, CoreTime, Datum, Decimal, FieldType, FieldTypeCode, MySqlDuration, MysqlEnum, MysqlSet, StringDatum, Time, TimeType, VectorFloat32};
use tidb_charset::Charset;

use crate::column::ColumnError;

/// Go `mysql.NotNullFlag`.
pub const NOT_NULL_FLAG: u32 = 1;

/// Go `CheckNotNull`'s `HasNotNullFlag || HasPreventNullInsertFlag`: a column
/// a DDL is turning NOT NULL already refuses a NULL.
fn refuses_null(field_type: &FieldType) -> bool {
    field_type.flags() & (NOT_NULL_FLAG | tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT) != 0
}
/// Go `mysql.UnsignedFlag`.
pub const UNSIGNED_FLAG: u32 = 32;

/// Whether a NOT NULL violation fails the statement or is downgraded to a
/// warning plus the type's zero value -- Go's `errctx.Level` for
/// `ErrGroupBadNull` / `ErrGroupNoDefault`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullLevel {
    /// Go `errctx.LevelError`.
    Error,
    /// Go `errctx.LevelWarn`.
    Warn,
}

impl NullLevel {
    /// Go `errctx.ResolveErrLevel(false, warn)`.
    pub fn from_is_error(is_error: bool) -> Self {
        if is_error {
            Self::Error
        } else {
            Self::Warn
        }
    }
}

/// Go `CheckNotNull`'s answer for a VECTOR column, which has no zero value to
/// fall back on: a plain error, so no error level turns it into a warning.
fn check_vector_not_null(field_type: &FieldType, column: &str) -> Result<(), ColumnError> {
    if field_type.code() == FieldTypeCode::VectorFloat32 {
        return Err(ColumnError::Mysql(tidb_terror::MysqlError::unknown(format!(
            "VECTOR column '{column}' cannot be null"
        ))));
    }
    Ok(())
}

/// Go `Column.HandleBadNull`: a NULL in a NOT NULL column either fails the
/// statement or becomes that column's zero value plus a warning.
///
/// Returns whether the value was replaced, so a caller that tracks "did this
/// row change" sees the substitution.
pub fn handle_bad_null(
    value: &mut Datum,
    field_type: &FieldType,
    column: &str,
    level: NullLevel,
    ctx: &dyn tidb_tblctx::MutateContext,
) -> Result<bool, ColumnError> {
    if !value.is_null() || !refuses_null(field_type) {
        return Ok(false);
    }
    check_vector_not_null(field_type, column)?;
    if level == NullLevel::Error {
        return Err(ColumnError::ColumnCannotBeNull(column.to_owned()));
    }
    ctx.append_sql_warn(tidb_context::SqlWarn::raised(
        tidb_context::WarningLevel::Warning,
        crate::table_errors::ERR_COLUMN_CANT_NULL
            .gen_with_stack_by_args(&[column.into()]),
    ));
    *value = get_zero_value(field_type);
    Ok(true)
}

/// [`handle_bad_null`] for `LOAD DATA`, Go `CheckNotNull`'s
/// `rowCntInLoadData > 0` arm: the NULL is reported as
/// `ErrWarnNullToNotnull` (1263) naming the file row, whichever level applies.
pub fn handle_bad_null_in_load_data(
    value: &mut Datum,
    field_type: &FieldType,
    column: &str,
    level: NullLevel,
    row: usize,
    ctx: &dyn tidb_tblctx::MutateContext,
) -> Result<bool, ColumnError> {
    if !value.is_null() || !refuses_null(field_type) {
        return Ok(false);
    }
    check_vector_not_null(field_type, column)?;
    let message = format!(
        "Column set to default value; NULL supplied to NOT NULL column '{column}' at row {row}"
    );
    if level == NullLevel::Error {
        return Err(ColumnError::Mysql(
            tidb_terror::MysqlError::from_terror(
                &crate::table_errors::ERR_WARN_NULL_TO_NOTNULL.gen_with_stack(message),
            ),
        ));
    }
    ctx.append_sql_warn(tidb_context::SqlWarn::of(
        tidb_context::WarningLevel::Warning,
        &crate::table_errors::ERR_WARN_NULL_TO_NOTNULL,
        message,
    ));
    *value = get_zero_value(field_type);
    Ok(true)
}

/// Go `table.GetZeroValue`: the value a column takes when its NULL is
/// tolerated rather than refused.
///
/// A type this tier does not otherwise model reaches the `Null` arm exactly
/// as Go's `switch` falls through to its zero `types.Datum`, which is also
/// NULL -- so the fallback is Go's own, not a gap papered over.
pub fn get_zero_value(field_type: &FieldType) -> Datum {
    let unsigned = field_type.flags() & UNSIGNED_FLAG != 0;
    let collation = field_type.collation();
    match field_type.code() {
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            if unsigned {
                Datum::UInt(0)
            } else {
                Datum::Int(0)
            }
        }
        FieldTypeCode::Year => Datum::Int(0),
        FieldTypeCode::Float => Datum::Float32(0.0),
        FieldTypeCode::Double => Datum::Real(0.0),
        // Go sets the datum's length and frac from the column, which is what
        // makes a DECIMAL(6,2) read back as `0.00` and not `0` -- and what the
        // key codec encodes under, so the zero value's index key is the one a
        // cast `0` produces.
        FieldTypeCode::NewDecimal => Datum::new_decimal(
            Decimal::from_int(0)
                .round_to_scale(field_type.decimal() as i32)
                .with_declared_shape(field_type.flen(), field_type.decimal()),
        ),
        // Go's `mysql.TypeString` arm is the one that is NOT an empty string:
        // a fixed-width BINARY(n) zero value is n zero BYTES, so the row on
        // disk carries the column's full declared width. Only the fixed-width
        // CHAR/BINARY code takes it -- VARBINARY stays empty, exactly as Go's
        // separate `TypeVarString` arm does.
        FieldTypeCode::String
            if field_type.flen() > 0 && field_type.charset() == Charset::Binary =>
        {
            Datum::String(StringDatum::new(
                vec![0u8; field_type.flen() as usize],
                collation,
            ))
        }
        FieldTypeCode::String
        | FieldTypeCode::VarString
        | FieldTypeCode::Varchar
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob => Datum::String(StringDatum::new(Vec::new(), collation)),
        FieldTypeCode::Duration => Datum::new_duration(
            MySqlDuration::from_nanoseconds(0, field_type.decimal())
                .unwrap_or_else(|_| MySqlDuration::from_nanoseconds(0, 0).expect("fsp 0 is valid")),
        ),
        FieldTypeCode::Date | FieldTypeCode::NewDate => zero_time(TimeType::Date, 0),
        FieldTypeCode::Datetime => zero_time(TimeType::DateTime, field_type.decimal()),
        FieldTypeCode::Timestamp => zero_time(TimeType::Timestamp, field_type.decimal()),
        FieldTypeCode::Bit => Datum::Bit(BinaryLiteral::from_uint(0, None)),
        FieldTypeCode::Set => Datum::new_set(MysqlSet::new(String::new(), 0), collation),
        FieldTypeCode::Enum => Datum::new_enum(MysqlEnum::new(String::new(), 0), collation),
        FieldTypeCode::Json => BinaryJSON::from_typed_value(&BinaryJSONValue::Null)
            .map_or(Datum::Null, Datum::new_json),
        // Go `types.ZeroVectorFloat32` = `InitVectorFloat32(0)`.
        FieldTypeCode::VectorFloat32 => Datum::new_vector_float32(VectorFloat32::init(0)),
        _ => Datum::Null,
    }
}

/// The all-zero calendar value of one temporal kind: Go's `types.ZeroDate`,
/// `ZeroDatetime` and `ZeroTimestamp`, which share the raw core `0`.
fn zero_time(kind: TimeType, fsp: i64) -> Datum {
    Time::new(CoreTime::from_raw(0), kind, fsp)
        .or_else(|_| Time::new(CoreTime::from_raw(0), kind, 0))
        .map_or(Datum::Null, Datum::new_time)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `Column.CheckNotNull`: a VECTOR column has no zero value, so NULL is
    /// an error whatever the level, in LOAD DATA too.
    #[test]
    fn a_null_vector_is_an_error_at_every_level() {
        let mut field_type = FieldType::new(FieldTypeCode::VectorFloat32);
        field_type.add_flags(NOT_NULL_FLAG);
        let ctx = tidb_tblctx::StaticMutateContext::new();
        let refused = |error: Result<bool, ColumnError>| {
            let Err(ColumnError::Mysql(error)) = error else {
                panic!("a NULL vector was accepted: {error:?}");
            };
            assert_eq!((error.code, error.message.as_str()), (1105, "VECTOR column 'v' cannot be null"));
        };
        for level in [NullLevel::Error, NullLevel::Warn] {
            refused(handle_bad_null(&mut Datum::Null, &field_type, "v", level, &ctx));
            refused(handle_bad_null_in_load_data(&mut Datum::Null, &field_type, "v", level, 1, &ctx));
        }
    }
}

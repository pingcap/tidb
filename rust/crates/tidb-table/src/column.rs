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

//! Go `pkg/table/column.go`'s `CastValue` / `CastColumnValue`: one value
//! converted into a column's type, returning `table.CastValue`'s own error.
//!
//! A statement caller completes that error and the warnings the cast raised
//! with its column and row (Go `completeInsertErr`, `handleUpdateError`,
//! `completeLoadErr`); that completion is the executor's, handed in as a
//! [`CastCompletion`]. `RawCast` is the caller that completes nothing.

use tidb_datatype::{Datum, FieldType};
use tidb_terror::MysqlError;
use tidb_expr::EvalErrorSql;

/// Go `table.Column`: the table's shared `*model.ColumnInfo`, embedded, and
/// what is built from it once, when the table is loaded.
#[derive(Clone, Debug)]
pub struct Column {
    /// Go's embedded `*model.ColumnInfo`, the pointer `TableInfo.Columns`
    /// holds.
    pub info: tidb_model::GoShared<tidb_model::ColumnInfo>,
    /// Go `Column.GeneratedExpr`: `GeneratedExprString` parsed (`source`),
    /// with the evaluable form a write fills the column from. `None` for an
    /// ordinary column. See [`crate::generated_column`].
    pub generated: Option<crate::generated_column::GeneratedColumn>,
    /// Go `DefaultValue` + `DefaultIsExpr` (`Column.DefaultExpr`): where the
    /// value of an omitted column comes from. `None` means no `DEFAULT` was
    /// written, which is not the same as a `DEFAULT NULL`. See
    /// [`crate::column_default`] for the computed forms.
    pub default_value: Option<crate::column_default::ColumnDefault>,
    /// Go `OriginDefaultValue`, decoded: what a row written BEFORE this
    /// column existed reads back as. `ADD COLUMN ... DEFAULT 7` gives the
    /// existing rows 7, not NULL, and the row bytes are never rewritten --
    /// the value is filled in on read.
    pub origin_default: Option<Datum>,
}

impl Column {
    /// Go `ToColumn`: an ordinary column over `info`, no default written.
    #[must_use]
    pub fn new(info: tidb_model::GoShared<tidb_model::ColumnInfo>) -> Self {
        Self {
            info,
            generated: None,
            default_value: None,
            origin_default: None,
        }
    }

    /// The shared `ColumnInfo`, read.
    #[track_caller]
    pub fn read(&self) -> tidb_hack::go_plain::GoRef<'_, tidb_model::ColumnInfo> {
        self.info.read()
    }

    /// Go `Column.GeneratedExpr`: the parsed generation expression.
    #[must_use]
    pub fn generated_expr(&self) -> Option<&tidb_ast::Expr> {
        self.generated.as_ref().map(|generated| &generated.source)
    }
}

/// Go `table.CastValue`'s returned `error`: a cast-family `terror` already
/// rendered with its identity, or the evaluation error Go returns unchanged
/// (a malformed JSON document, a VECTOR conversion), kept typed so the
/// statement still sees an evaluation error.
#[derive(Clone, Debug)]
pub enum CastError {
    /// A cast-family error (`ErrTruncatedWrongValueForField`,
    /// `ErrDataTooLong`, `ErrWarnDataOutOfRange`, ...), rendered, and the
    /// value `CastValue` returned beside it, which a statement that turns the
    /// error into a warning stores.
    Column(MysqlError, Box<Datum>),
    /// An evaluation error the cast returns as it is.
    Eval(tidb_exprctx::EvalError),
}

impl CastError {
    /// The code, SQLSTATE, message and identity this failure reports.
    #[must_use]
    pub fn to_mysql_error(self) -> MysqlError {
        match self {
            Self::Column(error, _) => error,
            Self::Eval(error) => error.to_mysql_error(),
        }
    }

    /// The error, and the value the cast returned beside it: what the
    /// conversion had produced, or NULL when it produced nothing.
    #[must_use]
    pub fn into_error_and_value(self) -> (MysqlError, Datum) {
        match self {
            Self::Column(error, value) => (error, *value),
            Self::Eval(error) => (error.to_mysql_error(), Datum::Null),
        }
    }
}

impl std::fmt::Display for CastError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.clone().to_mysql_error().message)
    }
}



/// Go `pkg/table`'s column helpers' failures (`CheckNotNull`,
/// `GetColDefaultValue`, `FillVirtualColumnValue`, `CastValue`), typed where
/// the executor tells them apart and rendered otherwise.
#[derive(Clone, Debug)]
pub enum ColumnError {
    /// Go `table.ErrColumnCantNull` (1048), naming the column.
    ColumnCannotBeNull(String),
    /// Go `table.ErrNoDefaultValue` (1364), naming the field.
    NoDefaultForField(String),
    /// A Go error already rendered with its identity.
    Mysql(MysqlError),
    /// A typed evaluation failure.
    Eval(tidb_exprctx::EvalError),
    /// A stored definition this layer cannot read (Go's parser errors).
    Parse(String),
}

/// A column failure raised while reading a stored row (the checksum's
/// origin default): Go's error with its identity, or the row decode
/// failure a stored definition this layer cannot read is.
impl From<ColumnError> for crate::tables::KvTableError {
    fn from(error: ColumnError) -> Self {
        match error {
            ColumnError::ColumnCannotBeNull(column) => Self::Mysql(MysqlError::from_terror(
                &crate::table_errors::ERR_COLUMN_CANT_NULL
                    .gen_with_stack_by_args(&[(&column).into()]),
            )),
            ColumnError::NoDefaultForField(field) => Self::Mysql(MysqlError::from_terror(
                &crate::table_errors::ERR_NO_DEFAULT_VALUE
                    .gen_with_stack_by_args(&[(&field).into()]),
            )),
            ColumnError::Mysql(error) => Self::Mysql(error),
            ColumnError::Eval(error) => Self::Mysql(error.to_mysql_error()),
            ColumnError::Parse(message) => Self::Decode(message),
        }
    }
}

impl From<CastError> for ColumnError {
    fn from(error: CastError) -> Self {
        match error {
            CastError::Column(error, _) => Self::Mysql(error),
            CastError::Eval(error) => Self::Eval(error),
        }
    }
}


/// Go `table.CastValue`: the raw conversion before an INSERT/UPDATE caller
/// completes its error, including the exceptional `forceIgnoreTruncate`
/// switch used by virtual-column and union-scan materialization.
///
/// Reads and union scan retain the caller's type flags and raw error shape;
/// mutation callers complete diagnostics with their own column/row metadata.
pub fn cast_value(
    value: Datum,
    field_type: &FieldType,
    column: &str,
    ctx: &dyn tidb_tblctx::MutateContext,
    force_ignore_truncate: bool,
) -> Result<Datum, CastError> {
    cast_table_value_with_flags(
        value,
        field_type,
        column,
        ctx,
        tidb_exprctx::Columns::type_flags(ctx),
        force_ignore_truncate,
    )
}

/// Go CastColumnValue for a caller with explicit type-context flags, including
/// reorganization contexts whose flags differ from session expression flags.
pub fn cast_table_value_with_flags(
    value: Datum,
    field_type: &FieldType,
    column: &str,
    ctx: &dyn tidb_tblctx::MutateContext,
    flags: tidb_datatype::ConversionFlags,
    force_ignore_truncate: bool,
) -> Result<Datum, CastError> {
    cast_raw_value(value, field_type, column, ctx, flags, false, force_ignore_truncate)
}

/// Go `CastValue` with `returnErr`: for a caller that takes a failed conversion
/// as its answer, so the error comes back even where the statement would turn
/// it into a warning and keep the adjusted value.
pub fn cast_value_or_err(
    value: Datum,
    field_type: &FieldType,
    column: &str,
    ctx: &dyn tidb_tblctx::MutateContext,
) -> Result<Datum, CastError> {
    cast_raw_value(value, field_type, column, ctx, tidb_exprctx::Columns::type_flags(ctx), true, false)
}

fn cast_raw_value(
    value: Datum,
    field_type: &FieldType,
    column: &str,
    ctx: &dyn tidb_tblctx::MutateContext,
    flags: tidb_datatype::ConversionFlags,
    return_err: bool,
    force_ignore_truncate: bool,
) -> Result<Datum, CastError> {
    // Go CastColumnValue overrides only matching, on a cloned type. Keep the
    // catalog type and the output datum's declared collation unchanged.
    let legacy_enum_set = matches!(
        field_type.code(),
        tidb_datatype::FieldTypeCode::Enum | tidb_datatype::FieldTypeCode::Set
    ) && !ctx.new_collation_enabled()
        && tidb_datatype::new_collation_enabled();
    let legacy_type;
    let conversion_type = if legacy_enum_set {
        legacy_type = field_type.clone().with_collation_name("binary");
        &legacy_type
    } else {
        field_type
    };
    let cast = cast_column_value(
        value,
        conversion_type,
        column,
        0,
        ctx,
        &RawCast { return_err },
        force_ignore_truncate,
        flags,
    );
    // Go returns before it reads `forceIgnoreTruncate` under `returnErr`, and
    // with the error of `handleZeroDatetime`.
    let drops_error = force_ignore_truncate
        && !return_err
        && !matches!(
            field_type.code(),
            tidb_datatype::FieldTypeCode::Date
                | tidb_datatype::FieldTypeCode::Datetime
                | tidb_datatype::FieldTypeCode::Timestamp
        );
    let mut cast = match cast {
        // Go `forceIgnoreTruncate`: `err = nil` whatever the error is, and the
        // value the conversion left is the column's.
        Err(CastError::Column(_, value)) if drops_error => *value,
        Err(CastError::Eval(_)) if drops_error => Datum::Null,
        cast => cast?,
    };
    if legacy_enum_set {
        match &mut cast {
            Datum::Enum(_, collation) | Datum::Set(_, collation) => {
                *collation = field_type.collation();
            }
            _ => {}
        }
    }
    Ok(cast)
}

/// HandleTruncate runs before forceIgnoreTruncate; warnings already appended
/// by the type context survive suppression of the remaining error.
#[cold]
#[inline(never)]
fn handle_raw_cast_error(
    reported: MysqlError,
    ctx: &dyn tidb_tblctx::MutateContext,
    flags: tidb_datatype::ConversionFlags,
    force_ignore_truncate: bool,
) -> Result<(), CastError> {
    let pending = tidb_datatype::TruncationPolicy::new(
        flags.ignore_truncate_err(),
        flags.truncate_as_warning(),
    )
    .handle(
        Some(tidb_mysql::errors::SqlError {
            code: reported.code,
            state: tidb_mysql::errors::mysql_state(reported.code),
            message: reported.message.clone(),
            identity: reported.identity,
        }),
        |warning| {
            ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                warning.code,
                warning.message.clone(),
                warning.identity,
            ))
        },
    );
    if pending.is_some() && !force_ignore_truncate {
        Err(CastError::Column(reported, Box::new(Datum::Null)))
    } else {
        Ok(())
    }
}

/// Go's statement caller of `table.CastValue`: how the error the cast returns
/// and the warnings it raised are completed with the caller's column and row
/// (`InsertValues.handleErr` / `completeInsertErr`, `handleUpdateError`,
/// `completeLoadErr`, `doDupRowUpdate`'s handler). The executor owns every
/// completion except `RawCast`.
pub trait CastCompletion {
    /// Completes the error a conversion stage returned.
    fn complete_error(
        &self,
        error: tidb_mysql::errors::SqlError,
        source: &Datum,
        field_type: &FieldType,
        column: &str,
        row_index: usize,
    ) -> MysqlError;
    /// Completes a warning a conversion stage raised.
    fn complete_warning(
        &self,
        error: tidb_mysql::errors::SqlError,
        source: &Datum,
        field_type: &FieldType,
        column: &str,
        row_index: usize,
    ) -> MysqlError;
    /// Completes the error a conversion returned beside a value that the
    /// statement then keeps, with the error as a warning (IGNORE).
    fn complete_ignored_error(
        &self,
        error: tidb_mysql::errors::SqlError,
        source: &Datum,
        field_type: &FieldType,
        column: &str,
        row_index: usize,
    ) -> MysqlError {
        self.complete_error(error, source, field_type, column, row_index)
    }
    /// Whether warnings name the converted value rather than the source
    /// (`doDupRowUpdate` completes them after the cast).
    fn warns_with_converted_value(&self) -> bool {
        false
    }
    /// Whether `ErrTimestampInDSTTransition` reaches the caller
    /// (`InsertValues.handleErr`'s TIMESTAMP arm). `getRow` returns the bare
    /// error where that arm refuses the row: see `returns_handled_error`.
    fn completes_dst_transition(&self) -> bool {
        false
    }
    /// Whether the caller's error is the completed one: `getRow` completes an
    /// INSERT ... SELECT row's error only to decide what to do with it, and
    /// then returns the bare one.
    fn returns_handled_error(&self) -> bool {
        true
    }
    /// Go `CastValue`'s `returnErr`: the error of the conversion itself is
    /// returned, whatever the statement makes of truncated values.
    fn returns_conversion_error(&self) -> bool {
        false
    }
}

/// `table.CastValue` itself: no statement caller has attached a row, and the
/// error is the cast's own.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RawCast {
    /// Go `returnErr`.
    return_err: bool,
}

impl CastCompletion for RawCast {
    fn complete_error(
        &self,
        error: tidb_mysql::errors::SqlError,
        _: &Datum,
        _: &FieldType,
        _: &str,
        _: usize,
    ) -> MysqlError {
        MysqlError::from_sql_error(error)
    }

    fn complete_warning(
        &self,
        error: tidb_mysql::errors::SqlError,
        _: &Datum,
        _: &FieldType,
        _: &str,
        _: usize,
    ) -> MysqlError {
        MysqlError::from_sql_error(error)
    }

    fn returns_conversion_error(&self) -> bool {
        self.return_err
    }
}

#[allow(clippy::too_many_arguments)]
/// Go `castColumnValue`, with `completion` completing its diagnostics for
/// the statement caller.
pub fn cast_column_value(
    value: Datum,
    field_type: &FieldType,
    column: &str,
    row_index: usize,
    ctx: &dyn tidb_tblctx::MutateContext,
    completion: &dyn CastCompletion,
    force_ignore_truncate: bool,
    flags: tidb_datatype::ConversionFlags,
) -> Result<Datum, CastError> {
    if value.is_null() {
        return Ok(value);
    }
    // Go copies the Datum header, not its string payload. Keep the original
    // for diagnostics without cloning bytes on every generated-column read.
    let source = value;
    let value = &source;
    if let Some((converted_bytes, invalid_bytes)) =
        invalid_string_conversion(value, field_type, flags)
    {
        // Go convertToString returns its decoded bytes beside the charset
        // error without applying width production. CastColumnValue names and
        // handles that error before its final CHAR trailing-space pass.
        // Go `convertToIncorrectStringErr`.
        let invalid_hex: String = invalid_bytes
            .iter()
            .map(|byte| format!("\\x{byte:02X}"))
            .collect();
        handle_raw_cast_error(
            MysqlError::from_terror(
                &crate::table_errors::ERR_TRUNCATED_WRONG_VALUE_FOR_FIELD.fast_gen(
                    "Incorrect string value '%s' for column '%s'",
                    &[invalid_hex.into(), column.into()],
                ),
            ),
            ctx,
            flags,
            force_ignore_truncate,
        )?;
        let converted = if field_type.is_binary_string() {
            Datum::new_bytes_datum(converted_bytes)
        } else {
            Datum::new_collation_string_datum(converted_bytes, field_type.collation())
        };
        return Ok(truncate_trailing_spaces(converted, field_type));
    }
    cast_contextual_value(
        value,
        &source,
        field_type,
        column,
        row_index,
        ctx,
        completion,
        force_ignore_truncate,
        flags,
    )
}

#[allow(clippy::too_many_arguments)]
fn cast_contextual_value(
    value: &Datum,
    source: &Datum,
    field: &FieldType,
    column: &str,
    row: usize,
    ctx: &dyn tidb_tblctx::MutateContext,
    completion: &dyn CastCompletion,
    force_ignore: bool,
    flags: tidb_datatype::ConversionFlags,
) -> Result<Datum, CastError> {
    use tidb_terror::TerrorError;
    #[derive(Default)]
    struct Warnings(std::cell::RefCell<Vec<TerrorError>>);
    impl tidb_context::ConversionWarningAppender for Warnings {
        fn append_conversion_warning(&self, warning: TerrorError) {
            self.0.borrow_mut().push(warning);
        }
    }
    let warnings = Warnings::default();
    let zone = ctx.session_zone();
    let context = tidb_datatype::ConversionContext::new(
        flags,
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let result = value.convert_to_in_context(field, &context, &zone);
    let warning_source = match &result {
        Ok(converted) if completion.warns_with_converted_value() => &converted.value,
        _ => source,
    };
    // Conversion stages may emit several warnings before the final error.
    // Preserve their order and let the caller complete their text.
    for warning in warnings.0.into_inner() {
        let reported =
            completion.complete_warning(warning.to_sql_error(), warning_source, field, column, row);
        ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            reported.code,
            reported.message.clone(),
            reported.identity,
        ));
    }
    let converted = match result {
        Ok(converted) => converted,
        Err(error) => {
            if field.code() == tidb_datatype::FieldTypeCode::VectorFloat32 {
                return Err(CastError::Eval(tidb_exprctx::EvalError::Vector(
                    error.to_string(),
                )));
            }
            if let Some(eval) = json_write_error(&error) {
                return Err(CastError::Eval(eval));
            }
            // `ConvertTo` failed outright: the producer's error is what the
            // statement caller completes, as for any other conversion error.
            let producer = conversion_failure(source, field).to_sql_error();
            let error = if force_ignore {
                completion.complete_ignored_error(producer, source, field, column, row)
            } else {
                completion.complete_error(producer, source, field, column, row)
            };
            return Err(CastError::Column(error, Box::new(Datum::Null)));
        }
    };
    if completion.returns_conversion_error() {
        if let Some(error) = &converted.error {
            let error = completion.complete_error(error.to_sql_error(), source, field, column, row);
            return Err(CastError::Column(error, Box::new(converted.value)));
        }
    }
    if let Datum::Time(time) = converted.value {
        let invalid = converted
            .error
            .as_ref()
            .is_some_and(|error| error.to_sql_error().code == 1292);
        if time.is_zero()
            || time.invalid_zero()
            || (field.code() == tidb_datatype::FieldTypeCode::Timestamp && invalid)
        {
            return apply_zero_date(time, invalid, field, source, column, row, ctx, completion);
        }
    }
    if let Some(error) = converted.error {
        let mut raw = error.to_sql_error();
        // castColumnValue retitles only bare ErrTruncated, after ConvertTo.
        if raw.code == 1265
            && !matches!(
                field.code(),
                tidb_datatype::FieldTypeCode::Enum | tidb_datatype::FieldTypeCode::Set
            )
        {
            raw = tidb_datatype::types_errors::ERR_TRUNCATED_WRONG_VAL
                .gen_with_stack_by_args(&[
                    field.compact_str(false).into(),
                    datum_error_text(source).into(),
                ])
                .to_sql_error();
        }
        let warn = |reported: MysqlError| {
            ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                reported.code,
                reported.message.clone(),
                reported.identity,
            ));
        };
        if raw.code == tidb_errno::errcode::ErrTimeStampInDSTTransition {
            // Go `HandleTruncate` returns this one in every mode. Only
            // `InsertValues.handleErr` keeps the timestamp, already adjusted
            // past the gap, and reports `ErrTruncateWrongInsertValue`.
            if !completion.completes_dst_transition() {
                if force_ignore {
                    return Ok(truncate_trailing_spaces(converted.value, field));
                }
                return Err(CastError::Column(
                    completion.complete_error(raw, source, field, column, row),
                    Box::new(converted.value),
                ));
            } else {
                let handled = dst_transition_error(source, column, row);
                if flags.truncate_as_warning() {
                    warn(handled);
                } else if completion.returns_handled_error() {
                    return Err(CastError::Column(handled, Box::new(converted.value)));
                } else {
                    return Err(CastError::Column(
                        MysqlError::from_sql_error(raw),
                        Box::new(converted.value),
                    ));
                }
            }
        } else if !tidb_datatype::is_truncation_error_code(raw.code) {
            // Go `HandleTruncate` returns any other error whatever the flags.
            let error = if force_ignore {
                completion.complete_ignored_error(raw, source, field, column, row)
            } else {
                completion.complete_error(raw, source, field, column, row)
            };
            return Err(CastError::Column(error, Box::new(converted.value)));
        } else if flags.ignore_truncate_err() {
        } else if flags.truncate_as_warning() {
            let named =
                if completion.warns_with_converted_value() { &converted.value } else { source };
            warn(completion.complete_warning(raw, named, field, column, row));
        } else if !force_ignore {
            return Err(CastError::Column(
                completion.complete_error(raw, source, field, column, row),
                Box::new(converted.value),
            ));
        }
    }
    Ok(truncate_trailing_spaces(converted.value, field))
}

/// Runs the exact charset conversion Go performs before producing a string
/// value and returns both halves only when it found an invalid source group.
fn invalid_string_conversion(
    value: &Datum,
    field_type: &FieldType,
    flags: tidb_datatype::ConversionFlags,
) -> Option<(Vec<u8>, Vec<u8>)> {
    // Binary destinations cannot fail charset conversion. Avoid copying their
    // bytes in this error-only preflight; normal conversion produces them once.
    if field_type.charset() == tidb_charset::Charset::Binary {
        return None;
    }
    let (bytes, error) = value
        .string_conversion_encoding(field_type, flags)?
        .into_parts();
    error.map(|error| (bytes, error.invalid_bytes().to_vec()))
}

/// Go `table.truncateTrailingSpaces`: a non-binary `CHAR(M)` drops every
/// trailing ASCII space after width handling, including a retained space that
/// fitted inside `M`. Other string families and binary CHAR keep their bytes.
pub fn truncate_trailing_spaces(value: Datum, field_type: &FieldType) -> Datum {
    if field_type.code() != tidb_datatype::FieldTypeCode::String || field_type.is_binary_string() {
        return value;
    }
    let Datum::String(value) = value else {
        return value;
    };
    let collation = value.collation();
    let mut bytes = value.into_bytes();
    bytes.truncate(
        bytes
            .iter()
            .rposition(|byte| *byte != b' ')
            .map_or(0, |i| i + 1),
    );
    Datum::new_collation_string_datum(bytes, collation)
}

/// The error `types.Datum.ConvertTo` raises when a cast fails outright: the
/// producer's own error, before any statement caller completes it with a
/// column and a row (`completeInsertErr`, `handleUpdateError`,
/// `completeLoadErr`) -- `table.CastValue` returns it unchanged to an
/// `ON DUPLICATE KEY UPDATE` assignment and to an `UPDATE`.
///
/// Which producer raises which error, from the Go source:
///
/// | conversion | Go producer | message |
/// | --- | --- | --- |
/// | string -> int/uint/float/double/year | `getValidFloatPrefix` (`convert.go:563`) | `Truncated incorrect DOUBLE value: '<s>'` |
/// | string -> decimal, no leading number | `MyDecimal.FromString` (`mydecimal.go:415`) | `Truncated incorrect DECIMAL value: '<s>'` |
/// | string -> decimal, trailing garbage | bare `ErrTruncated`, re-titled by `castColumnValue` with `CompactStr` | `Truncated incorrect decimal(4,1) value: '<s>'` |
/// | string -> date/datetime/timestamp/time | `ErrWrongValue` | `Incorrect date value: '<s>'` |
///
/// Measured against TiDB for every row, with
/// `insert into k (id) values (1) on duplicate key update <col> = <value>`.
#[cold]
#[inline(never)]
fn conversion_failure(source: &Datum, field_type: &FieldType) -> tidb_terror::TerrorError {
    use tidb_datatype::{EvalType, FieldTypeCode};

    let text = datum_error_text(source);
    let temporal = matches!(
        field_type.code(),
        FieldTypeCode::Timestamp
            | FieldTypeCode::Datetime
            | FieldTypeCode::Date
            | FieldTypeCode::Duration
    );
    let source_is_string = matches!(source, Datum::Bytes(_) | Datum::String(_));
    let truncated = |kind: String| {
        tidb_datatype::types_errors::ERR_TRUNCATED_WRONG_VAL
            .gen_with_stack_by_args(&[kind.into(), text.clone().into()])
    };
    if temporal || !source_is_string {
        return wrong_value(field_type, &text);
    }
    match field_type.eval_type() {
        EvalType::Int | EvalType::Real => truncated("DOUBLE".to_owned()),
        // `FromString` fails outright without a leading number and truncates
        // with one; only the first names `DECIMAL`.
        EvalType::Decimal => truncated(if starts_with_number(&text) {
            field_type.compact_str(false)
        } else {
            "DECIMAL".to_owned()
        }),
        _ => wrong_value(field_type, &text),
    }
}

/// Go `types.ErrWrongValue.GenWithStackByArgs(types.TypeStr(tp), str)`.
fn wrong_value(field_type: &FieldType, text: &str) -> tidb_terror::TerrorError {
    tidb_datatype::types_errors::ERR_WRONG_VALUE.gen_with_stack_by_args(&[
        tidb_datatype::type_str(field_type.code()).into(),
        text.into(),
    ])
}

/// Go `InsertValues.handleErr`'s TIMESTAMP arm for `ErrTimestampInDSTTransition`:
/// `exeerrors.ErrTruncateWrongInsertValue.GenWithStackByArgs(...)`.
fn dst_transition_error(source: &Datum, column: &str, row: usize) -> MysqlError {
    MysqlError::from_terror(
        &tidb_exeerrors::ERR_TRUNCATE_WRONG_INSERT_VALUE
            .gen_with_stack_by_args(&[
                "timestamp".into(),
                datum_error_text(source).into(),
                column.into(),
                (row + 1).into(),
            ]),
    )
}

/// Whether Go's `MyDecimal.FromString` finds a number to read at all: it
/// reports `DECIMAL` when the string has no leading digits after an optional
/// sign, and a plain truncation when it read some and stopped.
fn starts_with_number(text: &str) -> bool {
    let rest = text.trim_start();
    let rest = rest.strip_prefix(['+', '-']).unwrap_or(rest);
    rest.starts_with(|c: char| c.is_ascii_digit() || c == '.')
}

/// Go `table.CastValue`'s temporal arm: runs `handleZeroDatetime` over the
/// converted value and turns its verdict into a stored value, a warning plus
/// a stored value, or a statement error.
///
/// `was_invalid` is Go's `tmIsInvalid` -- whether the conversion reported
/// `ErrWrongValue` -- and it is a separate input from "the value is zero"
/// because the two mean different things: a zero that the SOURCE asked for
/// is only a problem under `NO_ZERO_DATE`, while a zero that a FAILED
/// conversion produced is always one.
#[allow(clippy::too_many_arguments)]
#[inline(never)] // seldom run: kept out of its hot caller
fn apply_zero_date(
    converted: tidb_datatype::Time,
    was_invalid: bool,
    field_type: &FieldType,
    source: &Datum,
    column: &str,
    row_index: usize,
    ctx: &dyn tidb_tblctx::MutateContext,
    completion: &dyn CastCompletion,
) -> Result<Datum, CastError> {
    use crate::zero_date::ZeroDateAction;

    let action = crate::zero_date::handle_zero_datetime(
        field_type.code(),
        converted,
        was_invalid,
        ctx.date_modes(),
        // Go `mode.HasStrictMode() && !ignoreErr`, over the session's mode
        // and not the statement's error levels.
        ctx.strict_sql_mode() && !ctx.ignore_err(),
    );
    let wrong_value_for = |value: &Datum| {
        tidb_datatype::types_errors::ERR_WRONG_VALUE
            .gen_with_stack_by_args(&[
                tidb_datatype::type_str(field_type.code()).into(),
                datum_error_text(value).into(),
            ])
            .to_sql_error()
    };
    match action {
        ZeroDateAction::Store(value) => Ok(value),
        ZeroDateAction::WarnAndStore(value) => {
            // ODKU completes its warnings like the insert row, naming the
            // converted value it stores (`'0000-00-00 00:00:00'`).
            let reported = if completion.warns_with_converted_value() {
                completion.complete_warning(
                    wrong_value_for(&value),
                    &value,
                    field_type,
                    column,
                    row_index,
                )
            } else if ctx.strict_sql_mode()
                && was_invalid
                && field_type.code() == tidb_datatype::FieldTypeCode::Timestamp
                && !converted.is_zero()
            {
                // Go returns this one beside the zero value even under IGNORE.
                completion.complete_ignored_error(
                    wrong_value_for(source),
                    source,
                    field_type,
                    column,
                    row_index,
                )
            } else {
                completion.complete_error(
                    wrong_value_for(source),
                    source,
                    field_type,
                    column,
                    row_index,
                )
            };
            ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                reported.code,
                reported.message.clone(),
                reported.identity,
            ));
            Ok(value)
        }
        ZeroDateAction::Refuse => Err(CastError::Column(
            completion.complete_error(
                wrong_value_for(source),
                source,
                field_type,
                column,
                row_index,
            ),
            Box::new(Datum::Time(converted)),
        )),
    }
}

/// The `json`-class error a write into a JSON column reports as its own.
///
/// Go's `table.CastValue` returns the error `ParseBinaryJSONFromString`
/// produced unchanged, so a malformed document written into a JSON column is
/// 3140 with the parser's message -- NOT the generic 1366 "Incorrect json
/// value" that every other failed column cast reports. That distinction is
/// SQL-visible: it survives `sql_mode = ''` as an ERROR, because it is the
/// document that cannot exist, not a value that can be clamped.
pub fn json_write_error(error: &tidb_datatype::DatumValueError) -> Option<tidb_exprctx::EvalError> {
    match error {
        tidb_datatype::DatumValueError::InvalidJsonCharset => {
            Some(tidb_exprctx::EvalError::Json(tidb_exprctx::JsonError::InvalidCharset))
        }
        tidb_datatype::DatumValueError::Json(error) => {
            Some(tidb_expr::binary_json_error(error.clone()))
        }
        _ => None,
    }
}

/// A value as MySQL prints it inside a conversion error message.
pub fn datum_error_text(value: &Datum) -> String {
    // completeInsertErr calls Datum.ToString; keep the shared scalar/enum/set
    // spelling and the existing UTF-8 projection at this protocol boundary.
    String::from_utf8_lossy(&value.sql_bytes().unwrap_or_default()).into_owned()
}

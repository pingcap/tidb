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

//! A statement's results as the node's connection path shares them:
//! prepared-statement parameters bound to datums, result fields (Go
//! `recordSet.Fields()`), and the materialized and record-set result sources
//! the connection layer drains.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType, FieldTypeCode, UNSPECIFIED_LENGTH};
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};

use crate::SessionRecordSet;

use crate::domain::resultset_source::{ResultSetSource, StatementStatus};

/// Binds one `COM_STMT_EXECUTE` parameter list to the driver's datum domain.
///
/// Go `ExecBinaryParam` builds one datum per parameter kind: a signed width
/// becomes an Int, an unsigned one a UInt, FLOAT and DOUBLE their own real
/// domains, DECIMAL is parsed from its digits, and a NULL parameter is a NULL
/// datum. A string-family parameter is `types.NewDatum(string)` -- a string
/// datum in the default collation, the same datum a quoted literal in the
/// text protocol produces -- and only the BLOB family is `NewBytesDatum`.
/// Binding every string parameter as binary bytes made `c_last = ?` a
/// binary-collation comparison against a `utf8mb4` column, which this tier
/// evaluates locally after fetching the whole scanned range instead of
/// pushing it to the coprocessor (TPC-C ORDER_STATUS by customer name).
///
/// A DATE, DATETIME, TIMESTAMP or TIME parameter is parsed from its rendered
/// text under `context`, whose flags say whether a value that is no date
/// fails the statement or warns. So does a DECIMAL's text that is no decimal.
/// Other parameters do not call `context`.
///
/// # Errors
///
/// The refused time value or decimal.
pub fn exec_binary_param<'c>(
    values: &[tidb_param::PreparedValue],
    context: &dyn Fn() -> &'c dyn tidb_exprctx::Columns,
) -> Result<Vec<tidb_datatype::Datum>, tidb_terror::TerrorError> {
    // A fallible collect loses the exact size and reserves four slots even for one parameter.
    let mut params = Vec::with_capacity(values.len());
    for value in values {
        params.push(match value {
            tidb_param::PreparedValue::SignedLongLong(value) => {
                tidb_datatype::Datum::Int(*value)
            }
            tidb_param::PreparedValue::UnsignedLongLong(value) => {
                tidb_datatype::Datum::UInt(*value)
            }
            tidb_param::PreparedValue::String(bytes) => {
                tidb_datatype::Datum::new_string_datum(bytes.clone())
            }
            tidb_param::PreparedValue::Bytes(bytes) => {
                tidb_datatype::Datum::new_bytes_datum(bytes.clone())
            }
            tidb_param::PreparedValue::Float(value) => {
                tidb_datatype::Datum::Float32(f64::from(*value))
            }
            tidb_param::PreparedValue::Double(value) => tidb_datatype::Datum::Real(*value),
            tidb_param::PreparedValue::Decimal(digits) => {
                parse_decimal_param(digits, context)?
            }
            tidb_param::PreparedValue::Null => tidb_datatype::Datum::Null,
            // "even the type of parameter is TypeTimestamp, the return type
            // should also be Datetime".
            tidb_param::PreparedValue::Date(text) => {
                parse_time_param(context(), text, FieldTypeCode::Date, 0)?
            }
            tidb_param::PreparedValue::Datetime(text) => {
                parse_time_param(context(), text, FieldTypeCode::Datetime, i64::from(tidb_datatype::get_fsp(text)))?
            }
            tidb_param::PreparedValue::Duration { text, fsp } => {
                parse_time_param(context(), text, FieldTypeCode::Duration, i64::from(*fsp))?
            }
        });
    }
    Ok(params)
}

/// `ExecBinaryParam`'s `types.ParseDate`, `ParseDatetime` and `ParseDuration`
/// with its `HandleTruncate`.
fn parse_time_param(
    context: &dyn tidb_exprctx::Columns,
    text: &str,
    code: FieldTypeCode,
    fsp: i64,
) -> Result<Datum, tidb_terror::TerrorError> {
    let mut target = FieldType::new(code);
    target.set_decimal(fsp);
    let warnings = tidb_expr::constant::ConversionWarnings(context);
    let zone = context.time_zone();
    let conversion = tidb_datatype::ConversionContext::new(
        context.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let converted = Datum::new_string_datum(text)
        .convert_to_in_context(&target, &conversion, &zone)
        .map_err(|error| tidb_datatype::types_errors::ERR_WRONG_VALUE.generate(error.to_string()))?;
    match conversion.handle_truncate(converted.error) {
        Some(error) => Err(error),
        None => Ok(converted.value),
    }
}

/// `ExecBinaryParam`'s `MyDecimal.FromString` with its `HandleTruncate`. Text
/// that is a decimal reads no context. The digits before trailing garbage are
/// the value: Go passes over `ErrTruncated` itself, which still warns when the
/// statement takes truncation as a warning.
fn parse_decimal_param<'c>(
    digits: &[u8],
    context: &dyn Fn() -> &'c dyn tidb_exprctx::Columns,
) -> Result<Datum, tidb_terror::TerrorError> {
    use tidb_datatype::{types_errors, DecimalParseError};
    let text = String::from_utf8_lossy(digits);
    let (value, error) = tidb_datatype::Decimal::parse_mysql(&*text);
    let Some(error) = error else {
        return Ok(Datum::Decimal(value));
    };
    let error = match error {
        DecimalParseError::Truncated => types_errors::ERR_TRUNCATED.clone(),
        DecimalParseError::Overflow => types_errors::ERR_OVERFLOW.clone(),
        DecimalParseError::BadNumber => types_errors::ERR_BAD_NUMBER.clone(),
        DecimalParseError::TruncatedWrongValue => {
            types_errors::ERR_TRUNCATED_WRONG_VAL.fast_gen_by_args(&["DECIMAL".into(), text.as_ref().into()])
        }
    };
    let context = context();
    let warnings = tidb_expr::constant::ConversionWarnings(context);
    let zone = context.time_zone();
    let conversion = tidb_datatype::ConversionContext::new(
        context.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    match conversion.handle_truncate(Some(error)) {
        Some(error) if !types_errors::ERR_TRUNCATED.equal(Some(&error)) => Err(error),
        _ => Ok(Datum::Decimal(value)),
    }
}

/// The result fields of a `(name, FieldType)` output schema with no plan
/// names: no schema or table, and `org_name` mirroring the display name.
pub fn select_fields(columns: &[(String, FieldType)]) -> Vec<ResultFieldMetadata> {
    columns
        .iter()
        .map(|(name, field_type)| ResultFieldMetadata {
            schema: Default::default(),
            table: Default::default(),
            org_table: Default::default(),
            name: name.as_str().into(),
            org_name: name.as_str().into(),
            empty_org_name: false,
            field_type: result_field_type(field_type),
        })
        .collect()
}

/// Go `recordSet.Fields()`, which `colNames2ResultFields` derives from the
/// statement's output names and current database. A computed column has no
/// table and an empty `OrgName`. Without one name per column the result has
/// no fields to derive and takes [`select_fields`]' shape.
pub fn result_set_fields(
    columns: &[(String, FieldType)],
    (output_names, current_db): (&tidb_datatype::OutputNames, &str),
) -> Vec<ResultFieldMetadata> {
    if output_names.len() != columns.len() {
        return select_fields(columns);
    }
    let schema = columns
        .iter()
        .map(|(_, field_type)| result_field_type(field_type))
        .collect::<Vec<_>>();
    // The display name is the one the executor resolved for the result,
    // which the integration results pin.
    tidb_executor::adapter::col_names_to_result_field_metadata(
        &schema,
        output_names.iter(),
        current_db,
        columns.iter().map(|(name, _)| name.as_str()),
    )
}

fn result_field_type(field_type: &FieldType) -> ResultFieldTypeMetadata {
    // Go `ConvertColumnInfo` of a string type without a charset
    // (`first_value(enum_column)`): charset ID 0, which the result encoder
    // replaces by the results' charset, and four bytes a character.
    let without_charset = field_type.code().is_string() && field_type.charset_name().is_empty();
    ResultFieldTypeMetadata {
        code: field_type.code(),
        // Only the low 16 bits are MySQL wire column flags.
        flags: (field_type.flags() & u32::from(u16::MAX)) as u16,
        flen: length_to_option(field_type.flen()).map(|flen| flen as u32),
        decimal: length_to_option(field_type.decimal()).map(|decimal| decimal as u8),
        collation: if without_charset { tidb_charset::Collation::Utf8Mb4Bin } else { field_type.collation() },
    }
}

/// The field type a result field carries back: [`result_field_type`]'s
/// inverse.
pub fn field_type_of(metadata: &ResultFieldTypeMetadata) -> FieldType {
    let mut field_type = FieldType::new(metadata.code);
    field_type.set_flag(u32::from(metadata.flags));
    field_type.set_flen(metadata.flen.map_or(UNSPECIFIED_LENGTH, i64::from));
    field_type.set_decimal(metadata.decimal.map_or(UNSPECIFIED_LENGTH, i64::from));
    field_type.set_collation_name(metadata.collation.name());
    field_type
}

const fn length_to_option(length: i64) -> Option<i64> {
    if length == UNSPECIFIED_LENGTH {
        None
    } else {
        Some(length)
    }
}

/// The one-column `affected_rows` result set that carries a write outcome on
/// the text path (see the module documentation for why not an OK packet).
pub fn affected_rows_source(count: u64) -> MaterializedResultSetSource {
    let field_type = FieldType::new(FieldTypeCode::LongLong).with_unsigned(true);
    MaterializedResultSetSource::new(
        select_fields(&[("affected_rows".to_owned(), field_type)]),
        vec![vec![Datum::UInt(count)]],
    )
}

/// A prepared SELECT backed by the session-owned executor record set.
/// Keeping the session borrow in this source lets the wire writer pull native
/// chunks without first collecting every row into nested vectors.
pub struct PreparedRecordSet<'a> {
    state: SessionRecordSet<'a>,
    field_types: Vec<FieldType>,
}

impl ResultSetSource for PreparedRecordSet<'_> {
    fn statement_status(&self) -> Option<StatementStatus<'_>> {
        let session = self.state.session();
        Some(StatementStatus {
            warnings: session.wire_warning_count(),
            status: crate::domain::wire_status::session_status(session),
            affected_rows: session.statement_affected_rows(),
            last_insert_id: session.statement_insert_id(),
            info: session.statement_message().as_bytes(),
        })
    }

    fn new_chunk(&self) -> Option<Chunk> {
        Some(self.state.new_chunk())
    }

    fn field_types(&self) -> &[FieldType] {
        &self.field_types
    }

    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        self.state
            .next(chunk)
            .map_err(|error| error.to_mysql_error())
    }

    fn next_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
        let mut chunk = self.state.new_chunk();
        chunk.set_required_rows(max_rows as isize, max_rows);
        self.next_chunk(&mut chunk)?;
        Ok((0..chunk.num_rows())
            .map(|index| chunk.get_row(index).get_datum_row(&self.field_types))
            .collect())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(result_set_fields(
            self.state.columns(),
            self.state.output_names(),
        ))
    }

    fn column_infos(&self) -> Option<std::sync::Arc<crate::domain::resultset_source::ColumnInfoSlot>> {
        self.state.column_infos().cloned()
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.state.finish().map_err(|error| error.to_mysql_error())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        self.state.close().map_err(|error| error.to_mysql_error())
    }

    fn add_write_sql_resp_duration(&mut self, duration: std::time::Duration) {
        self.state.add_write_sql_resp_duration(duration);
    }

}

/// A fully materialized result-set source: the pipeline returns complete row
/// vectors, so batching only replays them to the incremental wire writer.
pub struct MaterializedResultSetSource {
    fields: Vec<ResultFieldMetadata>,
    rows: std::vec::IntoIter<Vec<Datum>>,
    /// The chunk an executor took from the allocator for this result's
    /// writer (Go `ExplainExec`'s record set), with its cells' types.
    write_chunk: tidb_goruntime::sync::Mutex<Option<Chunk>>,
    field_types: Vec<FieldType>,
    max_chunk_size: usize,
}

impl MaterializedResultSetSource {
    /// Wraps already-computed fields and rows.
    #[must_use]
    pub fn new(fields: Vec<ResultFieldMetadata>, rows: Vec<Vec<Datum>>) -> Self {
        Self {
            fields,
            rows: rows.into_iter(),
            write_chunk: tidb_goruntime::sync::Mutex::new(None),
            field_types: Vec::new(),
            max_chunk_size: 0,
        }
    }

    /// Writes the rows through `chunk`, which the statement's executor took
    /// from the session's allocator.
    #[must_use]
    pub fn with_write_chunk(mut self, chunk: Option<Chunk>, field_types: Vec<FieldType>) -> Self {
        // `Alloc` leaves `requiredRows` at the executor's `MaxChunkSize`.
        self.max_chunk_size = chunk.as_ref().map_or(0, Chunk::required_rows);
        self.write_chunk = tidb_goruntime::sync::Mutex::new(chunk);
        self.field_types = field_types;
        self
    }
}

impl ResultSetSource for MaterializedResultSetSource {
    fn new_write_chunk(&self) -> Option<Chunk> {
        self.write_chunk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Go `ExplainExec.Next`: `GrowAndReset(MaxChunkSize)`, then as many
    /// rows as the chunk's capacity holds.
    fn next_chunk(&mut self, chunk: &mut Chunk) -> Result<(), tidb_terror::MysqlError> {
        chunk.grow_and_reset(self.max_chunk_size);
        for row in self.rows.by_ref().take(chunk.capacity()) {
            for (column, datum) in row.iter().enumerate() {
                chunk.append_datum(column, datum);
            }
        }
        Ok(())
    }

    fn field_types(&self) -> &[FieldType] {
        &self.field_types
    }

    fn next_batch(
        &mut self,
        max_rows: usize,
    ) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
        Ok(self.rows.by_ref().take(max_rows.max(1)).collect())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(self.fields.clone())
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `ExecBinaryParam`'s string-family arm is `types.NewDatum(string)`:
    /// a string datum in the default collation, exactly what a quoted SQL
    /// literal produces. Binding it as `Datum::Bytes` (the binary collation)
    /// instead made a prepared `WHERE string_col = ?` incomparable to the
    /// coprocessor's own describable form, forcing the whole scanned range
    /// back for a local filter (TPC-C ORDER_STATUS's `c_last = ?` lookup by
    /// customer name). This must fail before the `exec_binary_param` fix
    /// and pass after it.
    #[test]
    fn a_binary_protocol_string_parameter_binds_the_same_datum_kind_as_a_text_literal() {
        let bound =
            exec_binary_param(&[tidb_param::PreparedValue::String(b"BARBARBAR".to_vec())], &|| &tidb_exprctx::NoColumns).unwrap();
        assert_eq!(bound.len(), 1);
        assert!(
            matches!(bound[0], Datum::String(_)),
            "a string-family binary parameter must bind a string datum, not {:?}",
            bound[0]
        );
        assert_eq!(
            bound[0],
            Datum::new_string_datum(b"BARBARBAR".to_vec()),
            "the collation must be TiDB's default (utf8mb4_bin), matching a literal"
        );

        // The BLOB family stays a bytes datum, as Go's `NewBytesDatum` arm is.
        let blob = exec_binary_param(&[tidb_param::PreparedValue::Bytes(b"raw".to_vec())], &|| &tidb_exprctx::NoColumns).unwrap();
        assert_eq!(blob[0], Datum::new_bytes_datum(b"raw".to_vec()));
    }
}

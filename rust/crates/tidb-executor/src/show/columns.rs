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

//! Go `NewColDesc` and `ShowExec.fetchShowColumns`' cells: the column
//! description rows SHOW COLUMNS / DESCRIBE answer and the cells
//! `information_schema.COLUMNS` shares with them.

use tidb_datatype::{Datum, strict_integer_display_width};

use tidb_datatype::datum_text::sysvar_datum_text as datum_text;
use crate::DriverError;

/// The `Type` cell of a `SHOW COLUMNS`/`DESCRIBE` row: Go `NewColDesc`'s
/// `col.GetTypeDesc()`.
fn type_desc_cell(field_type: &tidb_datatype::FieldType) -> Datum {
    Datum::Bytes(
        field_type
            .type_desc(strict_integer_display_width())
            .into_bytes(),
    )
}

/// The text of a column's SETTLED `DEFAULT`, as every surface that prints one
/// renders it.
///
/// Go stores the default as a string and each printer -- `pkg/executor/show.go`
/// for both `SHOW CREATE TABLE` and `SHOW COLUMNS`, and
/// `pkg/infoschema`'s `COLUMN_DEFAULT` -- carries the SAME `TypeBit` branch:
/// a `BIT` column's stored bytes print through
/// `BinaryLiteral.ToBitLiteralString(true)`, so `DEFAULT 250` and
/// `DEFAULT b'11111010'` both read back as `b'11111010'`. Every other type
/// prints its stored text.
pub fn column_default_text(
    value: &Datum,
    field_type: &tidb_datatype::FieldType,
) -> Option<String> {
    if field_type.code() == tidb_datatype::FieldTypeCode::Bit {
        return match value {
            Datum::Null => None,
            Datum::String(_)
            | Datum::Bytes(_)
            | Datum::Raw(_)
            | Datum::BinaryLiteral(_)
            | Datum::Bit(_) => Some(
                tidb_datatype::BinaryLiteral::from(value.go_bytes()).to_bit_literal_string(true),
            ),
            // Anything else never settled into the column's own domain;
            // rendering it as bits would invent a value it does not hold.
            other => datum_text(other),
        };
    }
    datum_text(value)
}

/// The SQL-visible text of one LITERAL column default.
///
/// Go stores a version-1-and-later `TIMESTAMP` default as a UTC wall clock,
/// then `GetColDefaultValue` projects it into the reading session before any
/// metadata surface prints it. Version 0 uses the system zone as the source;
/// [`tidb_table::column_default::materialize_stored_literal`] owns that
/// version boundary. Other types do not pass through this cast here: their
/// stored metadata spelling is the spelling SHOW and INFORMATION_SCHEMA
/// report.
pub fn literal_column_default_text(
    value: &Datum,
    column: &tidb_model::ColumnInfo,
    flags: tidb_datatype::ConversionFlags,
    session_zone: &tidb_datatype::SessionTimeZone,
) -> Result<Option<String>, tidb_datatype::DatumValueError> {
    if column.field_type.code() != tidb_datatype::FieldTypeCode::Timestamp {
        return Ok(column_default_text(value, &column.field_type));
    }
    let converted = tidb_table::column_default::materialize_stored_literal(
        value,
        &column.field_type,
        column.version,
        &tidb_datatype::ConversionContext::new(
            flags,
            tidb_datatype::ConversionLocation::from_time_zone(session_zone),
            &tidb_context::IGNORE_CONVERSION_WARNINGS,
        ),
        session_zone,
    )?;
    if let Some(error) = converted.error {
        return Err(tidb_datatype::DatumValueError::Comparison(error.message().to_owned()));
    }
    Ok(match converted.value {
        Datum::Time(time) => Some(time.to_string()),
        other => column_default_text(&other, &column.field_type),
    })
}

/// Go `NewColDesc`'s `Collation` cell: the column's own collation name, and
/// NULL for anything with no character set -- a numeric or temporal column,
/// and a binary-charset string column alike (captured: `varbinary`, `binary`,
/// `blob` and `longblob` all report NULL).
fn column_collation_cell(field_type: &tidb_datatype::FieldType) -> Datum {
    if field_type.has_charset() {
        Datum::Bytes(field_type.collation_name().as_bytes().to_vec())
    } else {
        Datum::Null
    }
}

/// Go `table.defaultPrivileges`.
const DEFAULT_PRIVILEGES: &str = "select,insert,update,references";

/// Go `table.ColDesc`: what `SHOW COLUMNS` and `information_schema.COLUMNS`
/// say of a column. The type and the privileges are the readers' own.
pub struct ColDesc {
    /// Go `Charset`: NULL without a character set.
    pub charset: Datum,
    /// Go `Collation`: NULL without a character set.
    pub collation: Datum,
    /// Go `Null`.
    pub null: &'static str,
    /// Go `Key`.
    pub key: &'static str,
    /// Go `DefaultValue`, printed with `%v`.
    pub default_value: Option<Vec<u8>>,
    /// Go `Extra`.
    pub extra: String,
}

/// Go `table.NewColDesc`.
pub fn new_col_desc(column: &tidb_model::ColumnInfo) -> ColDesc {
    use tidb_datatype::{FieldTypeCode, FieldTypeFlags};
    let field_type = &column.field_type;
    // A column carrying `NoDefaultValueFlag` reports no default, whatever
    // value its metadata still stores (a NOT NULL TEXT/BLOB given
    // `DEFAULT ''` under a non-strict sql_mode).
    let default = (!field_type.has_flag(FieldTypeFlags::NO_DEFAULT_VALUE))
        .then(|| column.get_default_value())
        .filter(|value| !value.is_nil());
    let default_value = default.map(|value| {
        let mut text = value.go_format_bytes();
        if matches!(field_type.code(), FieldTypeCode::Timestamp | FieldTypeCode::Datetime)
            && text.eq_ignore_ascii_case(CURRENT_TIMESTAMP.as_bytes())
            && field_type.decimal() > 0
        {
            text.extend_from_slice(format!("({})", field_type.decimal()).as_bytes());
        }
        text
    });
    let charset = if field_type.has_charset() {
        Datum::Bytes(field_type.charset_name().as_bytes().to_vec())
    } else {
        Datum::Null
    };
    ColDesc {
        charset,
        collation: column_collation_cell(field_type),
        null: if field_type.has_flag(FieldTypeFlags::NOT_NULL) { "NO" } else { "YES" },
        key: column_key_flag(field_type),
        default_value,
        extra: column_extra(column),
    }
}

/// Go `ast.CurrentTimestamp`.
const CURRENT_TIMESTAMP: &str = "CURRENT_TIMESTAMP";

/// The default a TIMESTAMP column of `table_name` prints, in the session's
/// time zone, when its description holds `stored`: Go `GetColDefaultValue`.
/// `None` when the stored text is printed: another type's, a zero time or
/// `CURRENT_TIMESTAMP`.
///
/// # Errors
/// A default that has no value.
pub fn timestamp_default_text(
    table_name: &str,
    column: &tidb_model::ColumnInfo,
    stored: &[u8],
    flags: tidb_datatype::ConversionFlags,
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<Option<String>, DriverError> {
    let current = stored.get(..CURRENT_TIMESTAMP.len()).is_some_and(|word| word.eq_ignore_ascii_case(CURRENT_TIMESTAMP.as_bytes()));
    if column.field_type.code() != tidb_datatype::FieldTypeCode::Timestamp || current || stored == b"0000-00-00 00:00:00" {
        return Ok(None);
    }
    if column.default_is_expr {
        return tidb_table::table_from_meta::default_value_from_meta(table_name, column, zone)
            .map(|value| datum_text(&value))
            .map_err(|error| DriverError::Exec(crate::ExecError::Eval(error)));
    }
    literal_column_default_text(&Datum::Bytes(stored.to_vec()), column, flags, zone).map_err(|_| {
        DriverError::from(
            tidb_table::table_errors::ERR_GET_DEFAULT_FAILED
                .gen_with_stack_by_args(&[column.name.original().to_owned().into()]),
        )
    })
}

/// One column's row of Go `ShowExec.fetchShowColumns`.
///
/// # Errors
/// A TIMESTAMP default that has no value.
pub fn show_columns_row(
    table_name: &str,
    column: &tidb_model::ColumnInfo,
    full: bool,
    ctx: &crate::StmtContext,
) -> Result<Vec<Datum>, DriverError> {
    let desc = new_col_desc(column);
    let default = match desc.default_value {
        None => Datum::Null,
        Some(stored) => {
            let converted =
                timestamp_default_text(table_name, column, &stored, ctx.show_default_conversion_flags(), &ctx.session_zone())?;
            Datum::Bytes(match converted {
                Some(converted) => converted.into_bytes(),
                None if column.field_type.code() == tidb_datatype::FieldTypeCode::Bit => {
                    tidb_datatype::BinaryLiteral::from(stored).to_bit_literal_string(true).into_bytes()
                }
                None => stored,
            })
        }
    };
    let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
    let mut row = vec![text(column.name.original()), type_desc_cell(&column.field_type)];
    if full {
        row.push(desc.collation);
    }
    row.extend([text(desc.null), text(desc.key), default, text(&desc.extra)]);
    if full {
        row.extend([text(DEFAULT_PRIVILEGES), text(&column.comment)]);
    }
    Ok(row)
}

/// Go `table.NewColDesc`'s `Extra` field.
fn column_extra(column: &tidb_model::ColumnInfo) -> String {
    use tidb_datatype::FieldTypeFlags;
    let field_type = &column.field_type;
    if field_type.has_flag(FieldTypeFlags::AUTO_INCREMENT) {
        "auto_increment".to_owned()
    } else if field_type.has_flag(FieldTypeFlags::ON_UPDATE_NOW) {
        // Go `OptionalFsp`.
        match field_type.decimal() {
            0 => "DEFAULT_GENERATED on update CURRENT_TIMESTAMP".to_owned(),
            fsp => format!("DEFAULT_GENERATED on update CURRENT_TIMESTAMP({fsp})"),
        }
    } else if column.is_generated() {
        if column.generated_stored { "STORED GENERATED" } else { "VIRTUAL GENERATED" }.to_owned()
    } else if column.default_is_expr {
        "DEFAULT_GENERATED".to_owned()
    } else {
        String::new()
    }
}

/// Go `mysql.NotNullFlag`.
pub(crate) const NOT_NULL_FLAG: u32 = 1;

/// Go `NewColDesc`'s key flag, shared by `SHOW COLUMNS` and
/// `information_schema.COLUMNS`: what the flags of the column's type say, so
/// an index that set no flag (a foreign key's own index in CREATE TABLE) does
/// not show.
pub fn column_key_flag(field_type: &tidb_datatype::FieldType) -> &'static str {
    if field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY) {
        "PRI"
    } else if field_type.has_flag(tidb_datatype::FieldTypeFlags::UNIQUE_KEY) {
        "UNI"
    } else if field_type.has_flag(tidb_datatype::FieldTypeFlags::MULTIPLE_KEY) {
        "MUL"
    } else {
        ""
    }
}

#[cfg(test)]
mod column_description_source_tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

    #[test]
    fn test_desc() {
        // Direct port of pkg/table/column_test.go::TestDesc. The Go test
        // drives NewColDesc by replacing the column flags, then toggles the
        // generated-column storage bit and asks for both result schemas.
        let extra = |field_type: FieldType, set: fn(&mut tidb_model::ColumnInfo)| {
            let mut column = tidb_model::ColumnInfo { field_type, ..Default::default() };
            set(&mut column);
            new_col_desc(&column).extra
        };
        let long = || FieldType::new(FieldTypeCode::Long);
        let auto = FieldTypeFlags::AUTO_INCREMENT | FieldTypeFlags::NOT_NULL | FieldTypeFlags::PRI_KEY;
        assert_eq!(extra(long().with_flags(auto), |_| {}), "auto_increment");
        assert_eq!(extra(long().with_flags(FieldTypeFlags::MULTIPLE_KEY), |_| {}), "");
        let on_update = FieldType::new(FieldTypeCode::Timestamp)
            .with_decimal(0)
            .with_flags(FieldTypeFlags::UNIQUE_KEY | FieldTypeFlags::ON_UPDATE_NOW);
        assert_eq!(extra(on_update, |_| {}), "DEFAULT_GENERATED on update CURRENT_TIMESTAMP");
        let stored = |column: &mut tidb_model::ColumnInfo| {
            column.generated_expr_string = "a".to_owned();
            column.generated_stored = true;
        };
        assert_eq!(extra(long(), stored), "STORED GENERATED");
        assert_eq!(extra(long(), |column| column.generated_expr_string = "a".to_owned()), "VIRTUAL GENERATED");
        assert_eq!(extra(long(), |column| column.default_is_expr = true), "DEFAULT_GENERATED");

        assert_eq!(
            tidb_planner::show_schema::col_desc_field_names(false),
            ["Field", "Type", "Null", "Key", "Default", "Extra"]
        );
        assert_eq!(
            tidb_planner::show_schema::col_desc_field_names(true),
            [
                "Field",
                "Type",
                "Collation",
                "Null",
                "Key",
                "Default",
                "Extra",
                "Privileges",
                "Comment",
            ]
        );
    }
}

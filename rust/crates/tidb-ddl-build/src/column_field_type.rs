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

//! The ONE rule set turning a declared SQL column type into a [`FieldType`]:
//! the type code, the flen/decimal the declaration's arguments imply, and the
//! charset/collation stamp.
//!
//! Mirrors Go `pkg/ddl/add_column.go`'s `setCharsetCollationFlenDecimal`
//! together with the flen/decimal assignment Go's own parser
//! (`pkg/parser/parser.y`'s `FieldOpts`/`FieldLen`) performs before it, and
//! `adjustBlobTypesFlen`.
//!
//! # Why this is shared rather than per-tier
//!
//! There are two `CREATE TABLE` metadata builders in this workspace --
//! `tidb_executor::ddl`'s runnable-path one and `crate::table_info_build`'s
//! `TableInfo` one -- and four of the accept-then-discard bugs this campaign
//! found were the two disagreeing about the same statement. Their column-type
//! halves had drifted apart on five separate rules; captured from real TiDB
//! with `create table bt (a varchar(10) binary, b blob(100), c datetime(3),
//! d int unsigned, e int zerofill)`:
//!
//! ```text
//! `a` varchar(10)                    charset utf8mb4, collation utf8mb4_bin
//! `b` tinyblob                       CHARACTER_MAXIMUM_LENGTH 255
//! `c` datetime(3)                    DATETIME_PRECISION 3
//! `d` int(10) unsigned               flen 10, not 11
//! `e` int(10) unsigned zerofill      ZEROFILL implies UNSIGNED
//! ```
//!
//! so `BLOB(n)` promotes through the family, a fractional-seconds precision is
//! the DECIMAL and not the flen, an unsigned non-`BIGINT` integer is one digit
//! narrower (Go issue #4684), and `ZEROFILL` survives. Each of those was right
//! in exactly one of the two builders. Owning them once is what keeps the next
//! `CREATE`-time feature from having to be implemented twice.
//!
//! # `BINARY` is a collation modifier, NOT a charset
//!
//! Go's `typesNeedCharset` is a pure type-CODE test, so `VARCHAR(10) BINARY`
//! keeps its inherited charset and only takes that charset's default
//! collation (`OverwriteCollationWithBinaryFlag`). This workspace's
//! `field_type_has_charset` instead consults `BinaryFlag`, because Go tells
//! `BLOB` from `TEXT` by the charset its parser already stamped and these
//! share one type code. The two facts compose only if the flag tracks the
//! CHARSET -- an intrinsically binary type NAME, or a resolved charset of
//! `binary` -- and never the modifier. Captured: `varchar(10) CHARACTER SET
//! binary` restores as `varbinary(10)` reporting a NULL charset, while
//! `char(5) BINARY` under a `utf8mb4` table stays `char(5)` in
//! `utf8mb4`/`utf8mb4_bin`. The resolved pair itself is the caller's input.

use std::collections::HashSet;

use tidb_datatype::RuntimeCollator;
use tidb_ast::{ColumnType, ColumnTypeArg};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_datatype::{enum_set_display_length_from_lengths, FieldType, FieldTypeCode, FieldTypeFlags, UNSPECIFIED_LENGTH};
use tidb_charset::charset::get_charset_maxlen;
use tidb_goruntime::GoString;
use tidb_mysql::consts::MaxFieldVarCharLength;

/// Go `charset.CharsetBin`.
pub const BINARY_CHARSET: &str = "binary";

/// Why a declared column type cannot be built as written.
///
/// The message names the column and the clause, because both tiers report it
/// through an error of their own that would otherwise lose the detail.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColumnTypeError {
    /// Exact, self-contained explanation naming the offending declaration.
    pub reason: String,
}

impl ColumnTypeError {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for ColumnTypeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

/// The `FieldTypeCode` one declared type name denotes
/// ([`tidb_ast::type_code_of_name`], the parser's own mapping), refusing a
/// name this node cannot store.
pub fn column_type_code(declared: &ColumnType) -> Result<FieldTypeCode, ColumnTypeError> {
    declared.type_code().ok_or_else(|| {
        ColumnTypeError::new(format!(
            "type {} is not one this node can store",
            declared.name
        ))
    })
}

/// Whether the declared type NAME is intrinsically binary; see
/// [`tidb_ast::is_intrinsically_binary`].
///
/// This and a resolved charset of `binary` are the only two things that stamp
/// `BinaryFlag`; see the module doc for why the `BINARY` column MODIFIER
/// deliberately does not.
use tidb_ast::is_intrinsically_binary;

/// Go's parser flen/decimal assignment plus `setCharsetCollationFlenDecimal`.
///
/// `charset`/`collate` are the pair the caller already resolved for this
/// column (Go `getCharsetAndCollateInColumnDef` then
/// `OverwriteCollationWithBinaryFlag`); a type that carries no charset
/// overrides them with `binary`/`binary`, as Go does.
pub fn build_field_type(
    name: &str,
    declared: &ColumnType,
    charset: &str,
    collate: &str,
) -> Result<FieldType, ColumnTypeError> {
    let code = column_type_code(declared)
        .map_err(|error| ColumnTypeError::new(format!("column `{name}` has {error}")))?;
    let mut field_type = FieldType::new(code);
    if declared.unsigned {
        field_type.add_flags(FieldTypeFlags::UNSIGNED);
    }
    if declared.zerofill {
        field_type.add_flags(FieldTypeFlags::ZEROFILL);
    }

    // The parser's own job: read the declared arguments.
    let (mut flen, mut decimal) = (UNSPECIFIED_LENGTH, UNSPECIFIED_LENGTH);
    match code {
        FieldTypeCode::Enum | FieldTypeCode::Set => {
            if declared.args.is_empty() {
                return Err(ColumnTypeError::new(format!(
                    "column `{name}` declares {} with no members",
                    declared.name
                )));
            }
            field_type.set_elems(GoSharedSlice::from_vec(vec![
                GoString::default();
                declared.args.len()
            ]));
            // Go's member is the literal's own Go string: a latin1 client's
            // `'d\xE9'` is the bytes `d`, `E9` (carried here as a raw-byte
            // escape), which the default is matched against and which the
            // stored JSON then writes as U+FFFD.
            let member = |value: &str| tidb_hack::raw_bytes::str_to_bytes(value).into_owned();
            for (index, argument) in declared.args.iter().enumerate() {
                match argument {
                    ColumnTypeArg::Text(value) => field_type.set_elem(index, member(value)),
                    ColumnTypeArg::Bytes(value) => {
                        field_type.set_elem_with_binary_literal(index, value.as_slice(), true)
                    }
                }
            }
            flen = enum_set_display_length_from_lengths(
                code,
                declared.args.iter().map(|argument| match argument {
                    ColumnTypeArg::Text(value) => member(value).len(),
                    ColumnTypeArg::Bytes(value) => value.len(),
                }),
            );
        }
        // `FLOAT(M,D)` and `DOUBLE(M,D)` carry a precision AND a scale exactly
        // as DECIMAL does; captured, `float(10,2)` reports NUMERIC_PRECISION 10
        // / NUMERIC_SCALE 2 and restores as `float(10,2)`. A single-argument
        // `FLOAT(p)` never reaches here as a length: `ColumnType::
        // normalize_float_precision` has already turned it into a bare `FLOAT`
        // or a bare `DOUBLE`, so treating one argument as the flen is only the
        // conservative fallback.
        FieldTypeCode::NewDecimal | FieldTypeCode::Float | FieldTypeCode::Double => {
            match declared.args.as_slice() {
                [] => {}
                [precision] => flen = type_argument(name, &declared.name, precision)?,
                [precision, scale] => {
                    flen = type_argument(name, &declared.name, precision)?;
                    decimal = type_argument(name, &declared.name, scale)?;
                }
                _ => {
                    return Err(ColumnTypeError::new(format!(
                        "column `{name}` declares {} with more than two arguments",
                        declared.name
                    )))
                }
            }
        }
        // A fractional-seconds precision is the DECIMAL, not the flen; Go's
        // parser then derives the display width from it.
        FieldTypeCode::Timestamp | FieldTypeCode::Datetime | FieldTypeCode::Duration => {
            let fsp = match declared.args.as_slice() {
                [] => 0,
                [fsp] => type_argument(name, &declared.name, fsp)?,
                _ => {
                    return Err(ColumnTypeError::new(format!(
                        "column `{name}` declares {} with more than one argument",
                        declared.name
                    )))
                }
            };
            // An out-of-range fsp is NOT refused here: Go's parser stores it
            // and `checkColumnAttributes` refuses it afterwards with 1426.
            // See [`check_column_attributes`].
            decimal = fsp;
            let (base, _) = code.get_default_field_length_and_decimal();
            flen = if fsp == 0 { base } else { base + 1 + fsp };
        }
        FieldTypeCode::Geometry => {
            let geometry = tidb_datatype::GeometryType::from_name(&declared.name);
            field_type.set_geometry_type(geometry.expect("the name gave the code"));
        }
        FieldTypeCode::VectorFloat32 => {
            decimal = 0;
            match declared.args.as_slice() {
                [] => {}
                [dimensions] => flen = type_argument(name, &declared.name, dimensions)?,
                _ => {
                    return Err(ColumnTypeError::new(format!(
                        "column `{name}` declares VECTOR with more than one dimension"
                    )))
                }
            }
        }
        _ => match declared.args.as_slice() {
            [] => {}
            [length] => flen = type_argument(name, &declared.name, length)?,
            _ => {
                return Err(ColumnTypeError::new(format!(
                    "column `{name}` declares {} with more than one argument",
                    declared.name
                )))
            }
        },
    }

    // Go's parser stamps `BinaryFlag` while building the type, so it is
    // already set by the time `setCharsetCollationFlenDecimal` asks whether
    // this type carries a charset at all -- `BLOB` does not, `TEXT` does.
    //
    // The flag tracks the CHARSET being binary, never the `BINARY` modifier:
    // captured, `varchar(10) CHARACTER SET binary` restores as `varbinary(10)`
    // reporting a NULL charset, while `char(5) BINARY` under a `utf8mb4` table
    // stays `char(5)` in `utf8mb4`/`utf8mb4_bin`.
    if is_intrinsically_binary(&declared.name) || charset.eq_ignore_ascii_case(BINARY_CHARSET) {
        field_type.add_flags(FieldTypeFlags::BINARY);
    }

    field_type.set_flen(flen);
    field_type.set_decimal(decimal);
    set_charset_collation_flen_decimal(&mut field_type, charset, collate)?;
    // Go renders a DECIMAL declared with a zero precision as the type
    // default: `decimal(0,0)` and `decimal(0)` store and show as
    // `decimal(10,0)` (recorded in `r/ddl/column.result`).
    if code == FieldTypeCode::NewDecimal
        && flen == 0
        && (decimal == 0 || decimal == UNSPECIFIED_LENGTH)
    {
        let (default_flen, default_decimal) = code.get_default_field_length_and_decimal();
        field_type.set_flen(default_flen);
        field_type.set_decimal(default_decimal);
    }
    decode_enum_set_binary_literal_to_utf8(&mut field_type);
    Ok(field_type)
}

/// Go `setCharsetCollationFlenDecimal`, up to its closing
/// `checkTooBigFieldLengthAndTryAutoConvert`, which the callers run: the
/// column's charset and collation (`binary` for a type without one), and the
/// type's default length and decimal where they are unspecified.
///
/// # Errors
///
/// A BLOB/TEXT length whose charset is unknown.
pub fn set_charset_collation_flen_decimal(
    field_type: &mut FieldType,
    charset: &str,
    collate: &str,
) -> Result<(), ColumnTypeError> {
    let code = field_type.code();
    if field_type.has_charset() {
        field_type.set_charset_name(charset);
        field_type.set_collation_name(collate);
    } else {
        field_type.set_charset_name(BINARY_CHARSET);
        field_type.set_collation_name(BINARY_CHARSET);
    }
    let (default_flen, default_decimal) = code.get_default_field_length_and_decimal();
    if field_type.decimal() == UNSPECIFIED_LENGTH {
        field_type.set_decimal(default_decimal);
    }
    let flen = field_type.flen();
    if flen == UNSPECIFIED_LENGTH {
        // Go issue #4684: an unsigned integer other than BIGINT is one digit
        // narrower, because it never prints a sign.
        let narrower = field_type.has_flag(FieldTypeFlags::UNSIGNED)
            && code != FieldTypeCode::LongLong
            && code.is_type_integer();
        field_type.set_flen(default_flen - i64::from(narrower));
    } else {
        // Go `adjustBlobTypesFlen` takes the column's charset; a type without
        // one was resolved to `binary` above.
        let column_charset = field_type.charset_name().to_owned();
        adjust_blob_types_flen(field_type, code, flen, &column_charset)?;
    }
    Ok(())
}

/// Go `decodeEnumSetBinaryLiteralToUTF8`: an ENUM/SET member written as a
/// hex or bit literal is text in the column's charset, decoded to UTF-8 with
/// each invalid sequence replaced by `?` (`enum('a', 0x91) charset gbk`
/// stores `?`); the literal markers are then cleared.
pub(crate) fn decode_enum_set_binary_literal_to_utf8(field_type: &mut FieldType) {
    if !matches!(field_type.code(), FieldTypeCode::Enum | FieldTypeCode::Set) {
        return;
    }
    let encoding = tidb_charset::find_encoding(field_type.charset_name());
    for index in 0..field_type.elems().len() {
        if !field_type.elem_is_binary_literal(index) {
            continue;
        }
        let decoded = encoding.transform(
            field_type.elem(index).as_bytes(),
            tidb_charset::TransformOp::DECODE_REPLACE,
        );
        field_type.set_elem(index, decoded.bytes().to_vec());
    }
    field_type.clean_elem_binary_literals();
}

/// Go `processColumnFlags` (`pkg/ddl/add_column.go:1297`), the four flag rules
/// a column takes from its TYPE rather than from what was written:
///
/// ```text
/// func processColumnFlags(col *table.Column) {
///     if col.FieldType.EvalType().IsStringKind() {
///         if col.GetCharset() == charset.CharsetBin { col.AddFlag(mysql.BinaryFlag) }
///         else                                      { col.DelFlag(mysql.BinaryFlag) }
///     }
///     if col.GetType() == mysql.TypeBit {
///         // For BIT field, it's charset is binary but does not have binary flag.
///         col.DelFlag(mysql.BinaryFlag); col.AddFlag(mysql.UnsignedFlag)
///     }
///     if col.GetType() == mysql.TypeYear {
///         // For Year field, it's charset is binary but does not have binary flag.
///         col.DelFlag(mysql.BinaryFlag); col.AddFlag(mysql.ZerofillFlag)
///     }
///     // If you specify ZEROFILL for a numeric column, MySQL automatically
///     // adds the UNSIGNED attribute to the column.
///     if mysql.HasZerofillFlag(col.GetFlag()) { col.AddFlag(mysql.UnsignedFlag) }
/// }
/// ```
///
/// # This is why a `YEAR` column is UNSIGNED
///
/// Go's own comment says bit and year "won't show its unsigned flag in `show
/// create table`", which is why the flag is invisible in every catalog surface
/// and yet decides arithmetic. Captured from real TiDB over `create table y (a
/// year, b bit(8))` with the row `(1990, 1)`: `select a - 2000 from y` and
/// `select b - 2000 from y` are BOTH errors (Go's `ErrOverflow` 1690, "BIGINT
/// UNSIGNED value is out of range"), while `select a + 0 from y` is `1990` --
/// so it really is the unsigned SIGNATURE and not a blanket refusal. The same
/// capture prints `` `a` year(4) `` and `` `b` bit(8) `` in `SHOW CREATE
/// TABLE` and `year(4)`/`bit(8)` in `information_schema.columns`, with no
/// `unsigned` and no `zerofill` word anywhere.
///
/// # Order: this runs AFTER the flen is settled, never before
///
/// Go runs it at the END of `columnDefToCol`
/// (`processAndCheckDefaultValueAndColumn`), and the placement is load-bearing
/// rather than incidental: [`build_field_type`] narrows an unsigned integer's
/// default flen by one (Go issue #4684) and `YEAR` IS one of Go's
/// `IsTypeInteger` types, so stamping `UNSIGNED` before that point would turn
/// `year(4)` into `year(3)`. Both callers therefore call this on the FINISHED
/// field type.
///
/// The rules are idempotent, so a caller that runs it on both the create and
/// the modify path -- as Go does, via `columnDefToCol` and
/// `processColumnOptions` -- gets the same answer.
pub fn process_column_flags(field_type: &mut FieldType) {
    if field_type.eval_type().is_string_kind() {
        if field_type.charset_name() == BINARY_CHARSET {
            field_type.add_flags(FieldTypeFlags::BINARY);
        } else {
            field_type.del_flag(FieldTypeFlags::BINARY);
        }
    }
    if field_type.code() == FieldTypeCode::Bit {
        field_type.del_flag(FieldTypeFlags::BINARY);
        field_type.add_flags(FieldTypeFlags::UNSIGNED);
    }
    if field_type.code() == FieldTypeCode::Year {
        field_type.del_flag(FieldTypeFlags::BINARY);
        field_type.add_flags(FieldTypeFlags::ZEROFILL);
    }
    // Go: "If you specify ZEROFILL for a numeric column, MySQL automatically
    // adds the UNSIGNED attribute to the column." This arm is what carries
    // `YEAR` from the arm above to UNSIGNED, so the two must stay in this
    // order.
    if field_type.has_flag(FieldTypeFlags::ZEROFILL) {
        field_type.add_flags(FieldTypeFlags::UNSIGNED);
    }
}

/// Go `types.IsVarcharTooBigFieldLength` (`field_type.go:1470`): the declared
/// length is in CHARACTERS, so a wider charset lowers the ceiling.
///
/// # Errors
///
/// `ErrTooBigFieldLength` (1074) naming the column and its charset's ceiling.
pub fn is_varchar_too_big_field_length(
    flen: i64,
    name: &str,
    charset: &str,
) -> Result<(), tidb_terror::TerrorError> {
    let Ok(maxlen) = get_charset_maxlen(charset) else {
        return Ok(());
    };
    let maximum = MaxFieldVarCharLength / i64::try_from(maxlen).unwrap_or(1);
    if flen == UNSPECIFIED_LENGTH || flen <= maximum {
        return Ok(());
    }
    Err(tidb_datatype::types_errors::ERR_TOO_BIG_FIELD_LENGTH.gen_with_stack(format!(
        "Column length too big for column '{name}' (max = {maximum}); use BLOB or TEXT instead"
    )))
}

/// Go `checkColumnFieldLength` (`add_column.go:1323`), the last check of
/// `processAndCheckDefaultValueAndColumn`.
///
/// # Errors
///
/// As [`is_varchar_too_big_field_length`].
pub fn check_column_field_length(field_type: &FieldType, name: &str) -> Result<(), tidb_terror::TerrorError> {
    if field_type.code() == FieldTypeCode::Varchar {
        is_varchar_too_big_field_length(field_type.flen(), name, field_type.charset_name())?;
    }
    Ok(())
}

/// Go `checkTooBigFieldLengthAndTryAutoConvert` (issue #30328): outside
/// strict mode a VARCHAR longer than its charset allows becomes the BLOB or
/// TEXT that holds it. Returns the 1246 warning naming the conversion.
pub fn check_too_big_field_length_and_try_auto_convert(
    field_type: &mut FieldType,
    name: &str,
    strict: bool,
) -> Result<Option<String>, ColumnTypeError> {
    // Go attempts conversion only when IsVarcharTooBigFieldLength returns
    // ErrTooBigFieldLength. Charset lookup errors do not trigger conversion.
    if strict || check_column_field_length(field_type, name).is_ok() {
        return Ok(None);
    }
    let flen = field_type.flen();
    let charset = field_type.charset_name().to_owned();
    field_type.set_code(FieldTypeCode::Blob);
    adjust_blob_types_flen(field_type, FieldTypeCode::Blob, flen, &charset)?;
    let (from, to) = if charset == BINARY_CHARSET {
        ("VARBINARY", "BLOB")
    } else {
        ("VARCHAR", "TEXT")
    };
    Ok(Some(format!(
        "Converting column '{name}' from {from} to {to}"
    )))
}

/// Go `adjustBlobTypesFlen`: a declared `BLOB(n)`/`TEXT(n)` becomes whichever
/// member of the family actually holds `n` characters of this charset.
fn adjust_blob_types_flen(
    field_type: &mut FieldType,
    code: FieldTypeCode,
    flen: i64,
    charset: &str,
) -> Result<(), ColumnTypeError> {
    field_type.set_flen(flen);
    if code != FieldTypeCode::Blob {
        return Ok(());
    }
    let maxlen = get_charset_maxlen(charset)
        .map_err(|error| ColumnTypeError::new(format!("charset {charset}: {error}")))?;
    let length = flen.wrapping_mul(i64::try_from(maxlen).unwrap_or(1));
    const TINY_BLOB_MAX: i64 = 255;
    const BLOB_MAX: i64 = 65535;
    const MEDIUM_BLOB_MAX: i64 = 16_777_215;
    const LONG_BLOB_MAX: i64 = 4_294_967_295;
    if length <= TINY_BLOB_MAX {
        field_type.set_code(FieldTypeCode::TinyBlob);
        field_type.set_flen(TINY_BLOB_MAX);
    } else if length <= BLOB_MAX {
        field_type.set_flen(BLOB_MAX);
    } else if length <= MEDIUM_BLOB_MAX {
        field_type.set_code(FieldTypeCode::MediumBlob);
        field_type.set_flen(MEDIUM_BLOB_MAX);
    } else if length <= LONG_BLOB_MAX {
        field_type.set_code(FieldTypeCode::LongBlob);
        field_type.set_flen(LONG_BLOB_MAX);
    }
    Ok(())
}

/// One numeric argument of a declared type, refusing a string literal where a
/// length belongs.
fn type_argument(
    column: &str,
    type_name: &str,
    argument: &ColumnTypeArg,
) -> Result<i64, ColumnTypeError> {
    let ColumnTypeArg::Text(text) = argument else {
        return Err(ColumnTypeError::new(format!(
            "column `{column}` declares {type_name} with a non-numeric argument"
        )));
    };
    text.parse().map_err(|_| {
        ColumnTypeError::new(format!(
            "column `{column}` declares {type_name}({text}), whose argument is not a \
             non-negative integer this node can store"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::{build_field_type, check_column_attributes, process_column_flags};
    use tidb_ast::{ColumnType, ColumnTypeArg};
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

    /// Go `TestGeometryFieldType` (`pkg/parser/types/field_type_test.go`).
    #[test]
    fn test_geometry_field_type() {
        use tidb_datatype::GeometryType as G;
        let sql = "create table t (a geometry, b point, c linestring, d polygon, e multipoint, f multilinestring, g multipolygon, h geometrycollection, i geomcollection)";
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).unwrap() else { panic!("not a DDL") };
        let tidb_ast::DdlStmt::CreateTable(create) = &*ddl else { panic!("not CREATE TABLE") };
        let types: Vec<FieldType> =
            create.columns.iter().map(|column| build_field_type(&column.name, &column.ty, "utf8mb4", "utf8mb4_bin").unwrap()).collect();
        let expected = [
            (G::Geometry, "geometry"),
            (G::Point, "point"),
            (G::LineString, "linestring"),
            (G::Polygon, "polygon"),
            (G::MultiPoint, "multipoint"),
            (G::MultiLineString, "multilinestring"),
            (G::MultiPolygon, "multipolygon"),
            (G::GeometryCollection, "geomcollection"),
            (G::GeometryCollection, "geomcollection"),
        ];
        assert_eq!(types.len(), expected.len());
        for (field, (geometry, name)) in types.iter().zip(expected) {
            assert_eq!((field.code(), field.geometry_type()), (FieldTypeCode::Geometry, geometry));
            assert_eq!((field.charset_name(), field.collation_name()), ("binary", "binary"));
            assert_ne!(field.flags() & FieldTypeFlags::BINARY, 0);
            assert_eq!((field.compact_str(false).as_str(), field.info_schema_str(false).as_str()), (name, name));
            // The subtype is persisted, omitted for GEOMETRY.
            let json = serde_json::to_value(field).unwrap();
            assert_eq!(serde_json::from_value::<FieldType>(json.clone()).unwrap(), *field);
            let subtype = json.get("Subtype").and_then(serde_json::Value::as_u64);
            assert_eq!(subtype, (geometry != G::Geometry).then_some(geometry as u64), "{json}");
        }
        assert_ne!(types[0], types[1]);
        // Changing the type drops the subtype.
        let mut field = types[1].clone();
        field.set_code(FieldTypeCode::Blob);
        field.set_code(FieldTypeCode::Geometry);
        assert_eq!(field.geometry_type(), G::Geometry);
    }

    #[test]
    fn enum_constraint_reports_first_member_error_and_checks_charset() {
        let mut field = FieldType::new(FieldTypeCode::Enum)
            .with_charset_name("utf8mb4")
            .with_collation_name("utf8mb4_bin")
            .with_elems(["duplicate".to_owned(), "duplicate".to_owned(), "a".repeat(256)]);
        let error = super::check_column_value_constraint(&field).unwrap_err().refusal("c");
        assert_eq!(error.code, 1291);
        assert_eq!(error.message, "Column 'c' has duplicated value 'duplicate' in ENUM");

        field.set_charset_name("unknown_member_charset");
        let error = super::check_column_value_constraint(&field).unwrap_err().refusal("c");
        assert_eq!(error.code, 1105);
        assert_eq!(error.message, "Unknown charset unknown_member_charset");
    }

    #[test]
    fn varchar_conversion_follows_go_charset_and_blob_limits() {
        let mut field = FieldType::new(FieldTypeCode::Varchar);
        field.set_charset_name("unknown_member_charset");
        field.set_flen(65536);
        let check = |field: &mut FieldType| {
            super::check_too_big_field_length_and_try_auto_convert(field, "c", false).unwrap()
        };
        assert_eq!(check(&mut field), None);
        assert_eq!(field.code(), FieldTypeCode::Varchar);

        field.set_charset_name("BINARY");
        let warning = check(&mut field);
        assert_eq!(warning.as_deref(), Some("Converting column 'c' from VARCHAR to TEXT"));

        field.set_code(FieldTypeCode::Varchar);
        field.set_charset_name("utf8mb4");
        field.set_flen(1 << 30);
        assert!(check(&mut field).is_some());
        assert_eq!((field.code(), field.flen()), (FieldTypeCode::Blob, 1 << 30));

        field.set_code(FieldTypeCode::Varchar);
        field.set_flen(i64::MAX);
        assert!(check(&mut field).is_some());
        assert_eq!((field.code(), field.flen()), (FieldTypeCode::TinyBlob, 255));
    }

    /// The declared type of the one column of `CREATE TABLE probe (<decl>)`.
    fn parsed_type(declaration: &str) -> (String, tidb_ast::ColumnType) {
        let sql = format!("CREATE TABLE probe ({declaration})");
        let stmt = tidb_parser::parse(&sql).expect("the probe parses");
        let tidb_ast::Stmt::Ddl(ddl) = &stmt else {
            panic!("expected a DDL statement");
        };
        let tidb_ast::DdlStmt::CreateTable(create) = &**ddl else {
            panic!("expected CREATE TABLE");
        };
        let column = &create.columns[0];
        (column.name.clone(), column.ty.clone())
    }

    /// That column built under a `utf8mb4`/`utf8mb4_bin` table, which is what
    /// the captures below ran against.
    fn built(declaration: &str) -> FieldType {
        let (name, declared) = parsed_type(declaration);
        build_field_type(&name, &declared, "utf8mb4", "utf8mb4_bin")
            .expect("the probe declaration is buildable")
    }

    /// Go `decodeEnumSetBinaryLiteralToUTF8`: the binary charset's decode
    /// keeps the bytes, and the literal markers are cleared once decoded.
    #[test]
    fn binary_enum_members_keep_bytes_and_clear_literal_markers() {
        let declared = ColumnType {
            name: "ENUM".to_owned(),
            args: vec![
                ColumnTypeArg::Bytes(vec![0xff]),
                ColumnTypeArg::Bytes(vec![0x15]),
            ],
            unsigned: false,
            zerofill: false,
            binary: false,
            charset: None,
        };
        let field_type = build_field_type("raw", &declared, "binary", "binary")
            .expect("binary ENUM members are valid Go strings");

        assert_eq!(field_type.elem(0).as_bytes(), [0xff]);
        assert_eq!(field_type.elem(1).as_bytes(), [0x15]);
        assert!(!field_type.elem_is_binary_literal(0));
        assert!(!field_type.elem_is_binary_literal(1));
        assert_eq!(field_type.flen(), 1);
        assert_eq!(field_type.restore_bytes(), b"ENUM('\xff','\x15')");
    }

    /// Captured from real TiDB with `create table bt (a varchar(10) binary,
    /// b blob(100), c datetime(3), d int unsigned, e int zerofill)`:
    ///
    /// ```text
    /// `a` varchar(10)                 charset utf8mb4, collation utf8mb4_bin
    /// `b` tinyblob                    CHARACTER_MAXIMUM_LENGTH 255
    /// `c` datetime(3)                 DATETIME_PRECISION 3
    /// `d` int(10) unsigned            flen 10
    /// `e` int(10) unsigned zerofill   ZEROFILL survives
    /// ```
    ///
    /// Each of these was right in exactly ONE of the two `CREATE TABLE`
    /// metadata builders before they shared this rule set.
    #[test]
    fn the_five_rules_the_two_builders_disagreed_about() {
        // The `BINARY` modifier is a collation modifier and NEVER a charset:
        // no `BinaryFlag`, so `has_charset` stays true and SHOW reports
        // `utf8mb4` rather than NULL.
        let a = built("a varchar(10) binary");
        assert_eq!(a.code(), FieldTypeCode::Varchar);
        assert!(a.has_charset());
        assert_eq!(a.charset_name(), "utf8mb4");
        assert_eq!(a.flen(), 10);

        // `adjustBlobTypesFlen` promotes through the family by BYTES, and a
        // BLOB's charset is `binary` (one byte per character), so `blob(100)`
        // fits a TINYBLOB while the same length of `text` (utf8mb4, four bytes
        // per character) does not.
        let b = built("b blob(100)");
        assert_eq!((b.code(), b.flen()), (FieldTypeCode::TinyBlob, 255));
        let text = built("b2 text(100)");
        assert_eq!((text.code(), text.flen()), (FieldTypeCode::Blob, 65535));

        // A fractional-seconds precision is the DECIMAL, not the flen.
        let c = built("c datetime(3)");
        assert_eq!((c.flen(), c.decimal()), (23, 3));

        // Go issue #4684: an unsigned non-BIGINT integer is one digit narrower.
        assert_eq!(built("d int unsigned").flen(), 10);
        assert_eq!(built("d2 int").flen(), 11);
        assert_eq!(built("d3 bigint unsigned").flen(), 20);

        assert!(built("e int zerofill").has_flag(FieldTypeFlags::ZEROFILL));
    }

    /// Captured with `create table b2 (a varchar(10) character set binary,
    /// c varchar(10) charset gbk binary, d char(5) binary) charset utf8mb4`:
    /// `a` restores as `varbinary(10)` reporting a NULL charset, `c` keeps
    /// `gbk` and takes `gbk_chinese_ci` -- the charset's DEFAULT collation,
    /// not the `_bin` the keyword suggests -- and `d` stays `char(5)` in
    /// `utf8mb4`. So `BinaryFlag` tracks the CHARSET, never the modifier.
    #[test]
    fn binary_flag_tracks_the_charset_and_not_the_modifier() {
        let (name, declared) = parsed_type("a varchar(10) character set binary");
        let explicit = build_field_type(&name, &declared, "binary", "binary").expect("buildable");
        assert!(explicit.has_flag(FieldTypeFlags::BINARY));
        assert!(!explicit.has_charset());

        let modifier = built("d char(5) binary");
        assert!(!modifier.has_flag(FieldTypeFlags::BINARY));
        assert_eq!(modifier.charset_name(), "utf8mb4");
    }

    /// `FLOAT(M,D)` and `DOUBLE(M,D)` carry a precision AND a scale; captured,
    /// `float(10,2)` reports NUMERIC_PRECISION 10 / NUMERIC_SCALE 2.
    #[test]
    fn float_and_double_take_a_precision_and_a_scale() {
        let a = built("a float(10,2)");
        assert_eq!((a.flen(), a.decimal()), (10, 2));
        let b = built("b double(12,3)");
        assert_eq!((b.flen(), b.decimal()), (12, 3));
    }

    #[test]
    fn vector_keeps_an_optional_validated_dimension() {
        let dynamic = built("embedding vector");
        assert_eq!(dynamic.code(), FieldTypeCode::VectorFloat32);
        assert_eq!(dynamic.flen(), tidb_datatype::UNSPECIFIED_LENGTH);
        check_column_attributes(&dynamic).unwrap();

        let fixed = built("embedding vector(3)");
        assert_eq!(fixed.code(), FieldTypeCode::VectorFloat32);
        assert_eq!((fixed.flen(), fixed.decimal()), (3, 0));
        check_column_attributes(&fixed).unwrap();

        let explicit_element = built("embedding vector<float>(3)");
        assert_eq!(explicit_element, fixed);
        let zero = built("embedding vector(0)");
        check_column_attributes(&zero).unwrap();

        let oversized = built("embedding vector(16384)");
        let error = check_column_attributes(&oversized).unwrap_err();
        assert!(matches!(
            error,
            super::ColumnAttributeError::InvalidVectorDimension(message)
                if message == "vector cannot have more than 16383 dimensions"
        ));
    }

    /// The same column after [`process_column_flags`], which is what both
    /// `CREATE TABLE` builders run on the finished type.
    fn stamped(declaration: &str) -> FieldType {
        let mut field_type = built(declaration);
        process_column_flags(&mut field_type);
        field_type
    }

    /// Go `processColumnFlags`, arm by arm, in ABSOLUTE flag words.
    ///
    /// The whole flag word is asserted rather than one bit, because the bug
    /// this fixes was a flag that was never SET at all: an assertion that only
    /// says "UNSIGNED is on" would still pass over a field type that had
    /// gained three other flags it should not have.
    ///
    /// Captured from real TiDB over `create table y (a year, b bit(8), c int
    /// unsigned, d int zerofill, e varchar(5))` with the row `(1990, 1, 1, 1,
    /// 'x')`: `select a - 2000 from y`, `select b - 2000 from y`, `select c -
    /// 2000 from y` and `select d - 2000 from y` are all errors, while `select
    /// a + 0 from y` is `1990`.
    #[test]
    fn go_processcolumnflags_arm_by_arm() {
        const UNSIGNED: u32 = FieldTypeFlags::UNSIGNED;
        const ZEROFILL: u32 = FieldTypeFlags::ZEROFILL;
        const BINARY: u32 = FieldTypeFlags::BINARY;

        // Arm 3 then arm 4: YEAR takes ZEROFILL, which the last arm carries to
        // UNSIGNED. Neither word is DECLARED anywhere in `a year`.
        let year = stamped("a year");
        assert_eq!(year.flags(), ZEROFILL | UNSIGNED);
        // BOUNDARY: the flen must survive the new UNSIGNED. `YEAR` is one of
        // Go's `IsTypeInteger` types and `build_field_type` narrows an
        // unsigned integer's default flen by one, so running the flag pass
        // BEFORE the flen is settled would answer `year(3)`.
        assert_eq!(year.flen(), 4);

        // Arm 2: BIT takes UNSIGNED and NOT ZEROFILL -- a blanket
        // "binary-charset numeric type is zerofill" rule would answer
        // `ZEROFILL | UNSIGNED` here.
        let bit = stamped("b bit(8)");
        assert_eq!(bit.flags(), UNSIGNED);
        assert_eq!(bit.flen(), 8);

        // The DECLARED sources still stand on their own and are not clobbered
        // by the pass, and an unadorned integer gains nothing from it.
        assert_eq!(stamped("c int unsigned").flags(), UNSIGNED);
        assert_eq!(stamped("c2 int unsigned").flen(), 10);
        assert_eq!(stamped("d int zerofill").flags(), ZEROFILL | UNSIGNED);
        assert_eq!(stamped("d2 int").flags(), 0);
        assert_eq!(stamped("d3 int").flen(), 11);

        // Arm 1, both directions: the BINARY flag follows the resolved
        // CHARSET. A `utf8mb4` string keeps none...
        assert_eq!(stamped("e varchar(5)").flags(), 0);
        // ...while a type whose charset resolved to `binary` keeps it. This is
        // the arm's DEL direction: `build_field_type` already stamped BINARY
        // for the intrinsically binary name, and the pass must leave it.
        let blob = stamped("f blob(100)");
        assert_eq!(blob.flags(), BINARY);

        // BOUNDARY for arm 1's DEL direction: a string type that arrives
        // carrying BINARY but resolved to a character charset loses it. This
        // is the only case where the pass REMOVES a flag, so a port that kept
        // only the ADD half would still pass every assertion above.
        let mut mislabelled = built("g varchar(5)");
        mislabelled.add_flags(FieldTypeFlags::BINARY);
        process_column_flags(&mut mislabelled);
        assert_eq!(mislabelled.flags(), 0);

        // BOUNDARY for arms 2 and 3's own DEL: Go deletes BinaryFlag from BIT
        // and YEAR because "it's charset is binary but does not have binary
        // flag". Neither is string-kind, so arm 1 never reaches them and this
        // is the only thing that clears the bit.
        for declaration in ["h year", "i bit(8)"] {
            let mut field_type = built(declaration);
            field_type.add_flags(FieldTypeFlags::BINARY);
            process_column_flags(&mut field_type);
            assert_eq!(
                field_type.flags() & BINARY,
                0,
                "{declaration} must not keep BinaryFlag"
            );
        }

        // Idempotent, which is what lets the create and the modify path both
        // run it as Go does.
        let mut twice = built("j year");
        process_column_flags(&mut twice);
        let once = twice.flags();
        process_column_flags(&mut twice);
        assert_eq!(twice.flags(), once);
    }
}

/// One column's declared type is refused by Go's `checkColumnAttributes`
/// (`pkg/ddl/create_table.go:743-754`) or its ENUM/SET member check
/// (`pkg/ddl/add_column.go:1190-1203`), with the error Go raises.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnAttributeError {
    /// Go `types.ErrMBiggerThanD` (1427): `DECIMAL`/`FLOAT`/`DOUBLE` with a
    /// scale larger than its precision.
    MBiggerThanD,
    /// Go `types.ErrTooBigPrecision` (1426): a `DATETIME`/`TIMESTAMP`/`TIME`
    /// fractional-seconds precision outside 0..=6.
    TooBigPrecision {
        /// The declared precision.
        precision: i64,
        /// `types.MaxFsp`.
        maximum: i64,
    },
    /// Go `types.ErrDuplicatedValueInType` (1291): an ENUM or SET names the
    /// same member twice.
    DuplicatedValueInType {
        /// The repeated member, in its DECLARED spelling.
        value: String,
        /// `ENUM` or `SET`, as Go spells it in the message.
        type_name: &'static str,
    },
    /// Go `ErrTooLongValueForType` (3505), gated by
    /// `config.EnableEnumLengthLimit`.
    TooLongEnumSetValue,
    /// The declared ENUM or SET charset could not be resolved.
    InvalidEnumSetCharset(tidb_charset::CharsetError),
    /// Go `types.CheckVectorDimValid`'s plain HY000 error.
    InvalidVectorDimension(String),
    /// Go `dbterror.ErrNotSupportedYet` (1235) for a geometry column.
    Geometry,
}

impl ColumnAttributeError {
    /// The error Go raises for the declaring column `column`: the `types`
    /// definition with the column name where the `%-.192s` verbs put it, or
    /// `types.CheckVectorDimValid`'s plain HY000 error.
    #[must_use]
    pub fn refusal(&self, column: &str) -> tidb_terror::MysqlError {
        use tidb_datatype::types_errors as types;
        let error = match self {
            Self::MBiggerThanD => {
                types::ERR_M_BIGGER_THAN_D.gen_with_stack_by_args(&[column.into()])
            }
            Self::TooBigPrecision { precision, maximum } => types::ERR_TOO_BIG_PRECISION
                .gen_with_stack_by_args(&[
                    (*precision).into(),
                    column.into(),
                    (*maximum).into(),
                ]),
            Self::DuplicatedValueInType { value, type_name } => types::ERR_DUPLICATED_VALUE_IN_TYPE
                .gen_with_stack_by_args(&[
                    column.into(),
                    value.as_str().into(),
                    (*type_name).into(),
                ]),
            // Go `ErrTooLongValueForType.GenWithStackByArgs(col.Name)`.
            Self::TooLongEnumSetValue => tidb_dbterror::ERR_TOO_LONG_VALUE_FOR_TYPE
                .gen_with_stack_by_args(&[column.into()]),
            Self::InvalidEnumSetCharset(error) => {
                return tidb_terror::MysqlError::unknown(error.to_string());
            }
            Self::InvalidVectorDimension(message) => {
                return tidb_terror::MysqlError::unknown(message.as_str())
            }
            Self::Geometry => tidb_dbterror::ERR_NOT_SUPPORTED_YET
                .gen_with_stack_by_args(&["geometry columns".into()]),
        };
        tidb_terror::MysqlError::from_terror(&error)
    }
}

/// Go `checkColumnAttributes` (`pkg/ddl/create_table.go:743`): the decimal
/// and fractional-seconds bounds a built `FieldType` still has to satisfy
/// before the column can be created. The ENUM/SET member rules are Go's
/// separate `checkColumnValueConstraint`, [`check_column_value_constraint`].
///
/// Splitting this out of [`build_field_type`] is Go's own division of
/// labour: the parser stores whatever was written, and the DDL builder is
/// what refuses it. That is why `DATETIME(7)` is 1426 and not a parse error.
///
/// Captured from TiDB (the last two through the ENUM/SET check):
///
/// ```text
/// create table a5(a decimal(2,5))    -> 1427 For float(M,D), double(M,D) or
///     decimal(M,D), M must be >= D (column 'a').
/// create table b1(a datetime(7))     -> 1426 Too-big precision 7 specified
///     for 'a'. Maximum is 6.
/// create table a6(a enum('x','x'))   -> 1291 Column 'a' has duplicated value
///     'x' in ENUM
/// create table a6b(a set('y','y'))   -> 1291 ... 'y' in SET
/// ```
pub fn check_column_attributes(field_type: &FieldType) -> Result<(), ColumnAttributeError> {
    match field_type.code() {
        FieldTypeCode::NewDecimal | FieldTypeCode::Double | FieldTypeCode::Float => {
            if field_type.flen() < field_type.decimal() {
                return Err(ColumnAttributeError::MBiggerThanD);
            }
            // Go's parser refuses a DECIMAL precision above
            // `mysql.MaxDecimalWidth` (65) at declaration time with 1426
            // (`Too big precision %d specified for column '%-.192s'. Maximum
            // is %d.`) -- the same ErrTooBigPrecision template the datetime
            // family answers. Without this, `DECIMAL(66,2)` is accepted and
            // materialized, which go never does.
            if field_type.code() == FieldTypeCode::NewDecimal && field_type.flen() > 65 {
                return Err(ColumnAttributeError::TooBigPrecision {
                    precision: field_type.flen(),
                    maximum: 65,
                });
            }
        }
        FieldTypeCode::Datetime | FieldTypeCode::Duration | FieldTypeCode::Timestamp => {
            let decimal = field_type.decimal();
            if decimal != tidb_datatype::UNSPECIFIED_FSP
                && !(tidb_datatype::MIN_FSP..=tidb_datatype::MAX_FSP).contains(&decimal)
            {
                return Err(ColumnAttributeError::TooBigPrecision {
                    precision: decimal,
                    maximum: tidb_datatype::MAX_FSP,
                });
            }
        }
        FieldTypeCode::VectorFloat32 if field_type.flen() != tidb_datatype::UNSPECIFIED_LENGTH => {
            let dimensions = isize::try_from(field_type.flen()).unwrap_or(isize::MAX);
            tidb_datatype::check_vector_dim_valid(dimensions)
                .map_err(|error| ColumnAttributeError::InvalidVectorDimension(error.to_string()))?;
        }
        FieldTypeCode::Geometry if !tidb_datatype::geometry_enabled() => return Err(ColumnAttributeError::Geometry),
        _ => {}
    }
    Ok(())
}

/// Go `checkColumnValueConstraint` (`pkg/ddl/add_column.go:1176`): an ENUM
/// or SET member may not be longer than Go allows while
/// `config.GetGlobalConfig().EnableEnumLengthLimit` is on (read here, where Go
/// reads it), and no two members may share a collation key.
///
/// The duplicate-member test uses the type's COLLATION key, exactly as Go's
/// `ctor.Key(elem)` does, so under a case-insensitive collation
/// `ENUM('x','X')` is a duplicate too.
pub fn check_column_value_constraint(field_type: &FieldType) -> Result<(), ColumnAttributeError> {
    let code = field_type.code();
    if !matches!(code, FieldTypeCode::Enum | FieldTypeCode::Set) {
        return Ok(());
    }
    let collator = field_type.runtime_collator();
    let limit_length = tidb_config::config_tree::config::get_global_config().enable_enum_length_limit;
    let charset_width = get_charset_maxlen(field_type.charset_name())
        .map_err(ColumnAttributeError::InvalidEnumSetCharset)?;
    field_type.with_elems_visible(|members| {
        let mut seen = HashSet::with_capacity(members.len());
        for member in members {
            let key = collator.immutable_key(member.as_bytes());
            if limit_length && (key.len() > 255 || key.len().saturating_mul(charset_width) > 1020) {
                return Err(ColumnAttributeError::TooLongEnumSetValue);
            }
            if !seen.insert(key) {
                return Err(ColumnAttributeError::DuplicatedValueInType {
                    value: member.to_utf8_lossy_go(),
                    type_name: if code == FieldTypeCode::Set { "SET" } else { "ENUM" },
                });
            }
        }
        Ok(())
    })
}

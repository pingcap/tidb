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

//! The types of a cast's target and of a literal: Go's
//! `types.DefaultTypeForValue` and `adjustRetFtForCastString`.

use crate::wrap_cast::set_bin_chs_cln_flag;
use tidb_datatype::{FieldType, FieldTypeCode};

/// The result type `CAST(expr AS cast_type)` builds, with its character set
/// not yet settled (Go `ast.FuncCastExpr.Tp` as the parser leaves it).
pub fn cast_target(cast_type: &tidb_ast::CastType) -> Option<FieldType> {
    use tidb_ast::CastType;
    let ft = match cast_type {
        // parser.y `"SIGNED" OptInteger` and `"UNSIGNED" OptInteger`:
        // TypeLonglong + the binary charset/collation/flag, and UnsignedFlag.
        CastType::Signed | CastType::Unsigned => {
            let mut ft = FieldType::new(FieldTypeCode::LongLong);
            let (flen, decimal) = ft.code().get_default_field_length_and_decimal_for_cast();
            ft.set_flen(flen);
            ft.set_decimal(decimal);
            if matches!(cast_type, CastType::Unsigned) {
                ft.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
            }
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        CastType::Char { len, charset } => {
            let mut ft = FieldType::new(FieldTypeCode::VarString);
            if let Some(len) = len {
                ft.set_flen(*len);
            }
            // Go's `CHAR OptFieldLen OptBinary` rule: the `BINARY` suffix is
            // `IsBinary` (BinaryFlag + binary charset/collation); a named
            // charset resolves its default collation via
            // `charset.GetDefaultCollation` (parser.y:9971). The no-clause
            // shape takes the session charset — the recorded boundary here.
            match charset.as_deref() {
                Some("BINARY") => set_bin_chs_cln_flag(&mut ft),
                Some(name) => {
                    let collation = tidb_charset::get_default_collation(name).ok()?;
                    ft.set_charset_name(name.to_owned());
                    ft.set_collation_name(collation);
                }
                None => {}
            }
            ft
        }
        // parser.y `"BINARY" OptFieldLen`: TypeVarString, but a GIVEN length
        // switches the code to TypeString; the binary charset/collation/flag
        // are always set. An omitted length keeps TypeVarString, whose
        // missing default in `defaultLengthAndDecimalForCast` leaves flen
        // unspecified (no truncation).
        CastType::Binary { len } => {
            let mut ft = FieldType::new(match len {
                Some(_) => FieldTypeCode::String,
                None => FieldTypeCode::VarString,
            });
            set_bin_chs_cln_flag(&mut ft);
            if let Some(len) = len {
                ft.set_flen(*len);
            }
            ft
        }
        // parser.y `"DECIMAL" FloatOpt`: TypeNewDecimal + the binary
        // charset/collation/flag.
        CastType::Decimal { flen, scale } => {
            let mut ft = FieldType::new(FieldTypeCode::NewDecimal);
            ft.set_flen(*flen);
            ft.set_decimal(*scale);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        CastType::Date => {
            let mut ft = FieldType::new(FieldTypeCode::Date);
            ft.set_flen(10);
            ft.set_decimal(0);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        CastType::DateTime { fsp } => {
            let decimal = fsp.unwrap_or(0);
            let mut ft = FieldType::new(FieldTypeCode::Datetime);
            ft.set_flen(if decimal > 0 { 20 + decimal } else { 19 });
            ft.set_decimal(decimal);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        CastType::Time { fsp } => {
            let decimal = fsp.unwrap_or(0);
            let mut ft = FieldType::new(FieldTypeCode::Duration);
            ft.set_flen(if decimal > 0 { 11 + decimal } else { 10 });
            ft.set_decimal(decimal);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        // parser.y `"YEAR"`: TypeYear + the binary charset — the eval type
        // is still ETInt, so the evaluation arm is unchanged.
        CastType::Year => {
            let mut ft = FieldType::new(FieldTypeCode::Year);
            // YEAR has a column width of 4, but Go's parseCastType uses
            // GetDefaultFieldLengthAndDecimalForCast for a cast target.
            let (flen, decimal) = ft.code().get_default_field_length_and_decimal_for_cast();
            ft.set_flen(flen);
            ft.set_decimal(decimal);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        // parser.y `"DOUBLE"`: TypeDouble + the
        // defaultLengthAndDecimalForCast defaults {22, -1} + binary.
        CastType::Double => {
            let mut ft = FieldType::new(FieldTypeCode::Double);
            ft.set_flen(22);
            ft.set_decimal(tidb_datatype::UNSPECIFIED_LENGTH);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        // parser.y `"FLOAT" FloatOpt`: TypeFloat (p <= 24; p >= 25 folds to
        // `CastType::Double` at parse time) + the {12, -1} defaults + binary.
        CastType::Float => {
            let mut ft = FieldType::new(FieldTypeCode::Float);
            ft.set_flen(12);
            ft.set_decimal(tidb_datatype::UNSPECIFIED_LENGTH);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        CastType::Geometry(name) => {
            let mut ft = FieldType::new(FieldTypeCode::Geometry);
            ft.set_geometry_type(tidb_parser_types::GeometryType::from_name(name)?);
            set_bin_chs_cln_flag(&mut ft);
            ft
        }
        // parser.y `"JSON"`: TypeJSON + BinaryFlag|ParseToJSONFlag + the
        // default utf8mb4 charset/collation.
        CastType::Json => {
            let mut ft = FieldType::new(FieldTypeCode::Json);
            // expr_cast_parser.go applies the JSON-specific CAST defaults.
            ft.set_flen(4_194_304);
            ft.set_decimal(0);
            ft.add_flags(tidb_datatype::FieldTypeFlags::PARSE_TO_JSON);
            ft.add_flags(tidb_datatype::FieldTypeFlags::BINARY);
            ft.set_charset_name("utf8mb4");
            ft.set_collation_name("utf8mb4_bin");
            ft
        }
        // parser.y `"VECTOR" OptVectorElementType OptFieldLen`:
        // TypeTiDBVectorFloat32. Unlike the other targets, this rule sets
        // only CharsetBin/CollationBin — it does NOT add BinaryFlag.
        CastType::Vector { dimensions } => {
            let mut ft = FieldType::new(FieldTypeCode::VectorFloat32);
            if let Some(dimensions) = dimensions {
                ft.set_flen(*dimensions);
            }
            ft.set_decimal(0);
            ft.set_charset_name("binary");
            ft.set_collation_name("binary");
            ft
        }
    };
    Some(ft)
}

/// Go `decimalPrecisionToLength`: the characters a DECIMAL of this precision
/// and scale prints.
fn decimal_precision_to_length(ft: &FieldType) -> i64 {
    let precision = ft.flen();
    let scale = ft.decimal();
    if precision == tidb_datatype::UNSPECIFIED_LENGTH || scale == tidb_datatype::UNSPECIFIED_LENGTH {
        return tidb_datatype::UNSPECIFIED_LENGTH;
    }
    let mut ret = precision;
    if scale > 0 {
        ret += 1;
    }
    if !ft.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED) && precision > 0 {
        ret += 1; // for negative sign
    }
    ret.max(1)
}

/// Go `adjustRetFtForCastString` (`builtin_cast.go`): a `CAST(... AS CHAR)`
/// target with an unspecified width takes the width of the value the cast
/// produces, per the argument's family (and `CAST(json AS CHAR)` widens the
/// code to `TypeLongBlob`). Fixed `TypeString` targets return untouched, so
/// the caller gates on `VarString` — Go's own early return.
pub fn adjust_ret_ft_for_cast_string(ret_ft: &mut FieldType, arg_ft: &FieldType) {
    use tidb_datatype::FieldTypeFlags;
    const MAX_TINY_BLOB_SIZE: i64 = 255;
    const CAST_BLOB_FLEN: i64 = 65_535 * 4;
    const CAST_MEDIUM_BLOB_FLEN: i64 = 16_777_215 * 4;
    const MAX_LONG_BLOB_SIZE: i64 = 4_294_967_295;
    const UNSPECIFIED: i64 = tidb_datatype::UNSPECIFIED_LENGTH;

    // Go: `if retFt.GetType() == mysql.TypeString { return }` — only variable
    // length string types are estimated; every estimation arm also requires
    // `originalFlen == UnspecifiedLength`.
    if ret_ft.code() != FieldTypeCode::VarString || ret_ft.flen() != UNSPECIFIED {
        return;
    }
    if arg_ft.code() == FieldTypeCode::Null {
        return;
    }
    match arg_ft.eval_type() {
        tidb_datatype::EvalType::Int => {
            let flen = match arg_ft.code() {
                // issue 44786: sizing an int by its type width, not its
                // declared flen, so `CHAR(1)` cannot truncate `-1`.
                FieldTypeCode::Tiny => {
                    if arg_ft.has_flag(FieldTypeFlags::UNSIGNED) {
                        3
                    } else {
                        4
                    }
                }
                FieldTypeCode::Short => {
                    if arg_ft.has_flag(FieldTypeFlags::UNSIGNED) {
                        5
                    } else {
                        6
                    }
                }
                FieldTypeCode::Int24 => {
                    if arg_ft.has_flag(FieldTypeFlags::UNSIGNED) {
                        8
                    } else {
                        9
                    }
                }
                FieldTypeCode::Long => {
                    if arg_ft.has_flag(FieldTypeFlags::UNSIGNED) {
                        10
                    } else {
                        11
                    }
                }
                // BIGINT is 20 either way: both range endpoints print 20
                // characters.
                FieldTypeCode::LongLong => 20,
                FieldTypeCode::Year => 4,
                FieldTypeCode::Bit => arg_ft.flen(),
                // Go asserts Enum/Set never reach here (their
                // EnumSetAsIntFlag path is removed upstream of the call)
                // and leaves the target untouched otherwise.
                _ => return,
            };
            ret_ft.set_flen(flen);
        }
        tidb_datatype::EvalType::Real => {
            // TiDB formats float/double in `f` notation, so the width covers
            // the smallest denormal: 87 for float, 370 for double.
            let flen = match arg_ft.code() {
                FieldTypeCode::Float => 87,
                FieldTypeCode::Double => 370,
                _ => return,
            };
            ret_ft.set_flen(flen);
        }
        tidb_datatype::EvalType::Decimal => {
            ret_ft.set_flen(decimal_precision_to_length(arg_ft));
        }
        tidb_datatype::EvalType::Datetime | tidb_datatype::EvalType::Timestamp => {
            let mut flen = if arg_ft.code() == FieldTypeCode::Date {
                10 // MaxDateWidth
            } else {
                19 // MaxDatetimeWidthNoFsp
            };
            if arg_ft.decimal() > 0 {
                flen += 1 + arg_ft.decimal();
            }
            ret_ft.set_flen(flen);
        }
        tidb_datatype::EvalType::Duration => {
            let mut flen = 10; // MaxDurationWidthNoFsp
            if arg_ft.decimal() > 0 {
                flen += 1 + arg_ft.decimal();
            }
            ret_ft.set_flen(flen);
        }
        tidb_datatype::EvalType::Json => {
            ret_ft.set_flen(MAX_LONG_BLOB_SIZE);
            ret_ft.set_code(FieldTypeCode::LongBlob);
        }
        tidb_datatype::EvalType::VectorFloat32 => {}
        tidb_datatype::EvalType::String => {
            let flen = match arg_ft.code() {
                FieldTypeCode::String | FieldTypeCode::Varchar | FieldTypeCode::VarString => {
                    if arg_ft.flen() > 0 {
                        arg_ft.flen()
                    } else {
                        return;
                    }
                }
                FieldTypeCode::TinyBlob => MAX_TINY_BLOB_SIZE,
                FieldTypeCode::Blob => CAST_BLOB_FLEN,
                FieldTypeCode::MediumBlob => CAST_MEDIUM_BLOB_FLEN,
                FieldTypeCode::LongBlob => MAX_LONG_BLOB_SIZE,
                _ => return,
            };
            ret_ft.set_flen(flen);
        }
    }
}

/// Go `types.DefaultTypeForValue` for a `*MyDecimal`: the printed length plus
/// one for the decimal point, and the literal's own fractional digits.
pub fn decimal_literal_type(value: &tidb_datatype::Decimal) -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::NewDecimal);
    ft.set_flen_under_limit(value.to_string().chars().count() as i64);
    ft.set_decimal_under_limit(i64::from(value.scale()));
    ft.set_flen_under_limit(ft.flen() + 1);
    set_bin_chs_cln_flag(&mut ft);
    ft.add_flags(tidb_datatype::FieldTypeFlags::NOT_NULL);
    ft
}

/// Go `types.DefaultTypeForValue` for an `int64`/`uint64`: a `BIGINT` as wide
/// as the value's printed digits, with `UnsignedFlag` set exactly when the
/// literal did not fit the signed domain.
///
/// The flen counts the digits of the VALUE, not of the source text, because
/// Go measures `StrLenOfInt64Fast(x)` after the parse -- so `007` is flen 1.
pub fn int_literal_type(printed_len: usize, unsigned: bool) -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::LongLong);
    ft.set_flen(printed_len as i64);
    ft.set_decimal(0);
    set_bin_chs_cln_flag(&mut ft);
    ft.add_flags(tidb_datatype::FieldTypeFlags::NOT_NULL);
    if unsigned {
        ft.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
    }
    ft
}

/// Go `types.DefaultTypeForValue` for a `float64`: a binary, NOT NULL
/// `DOUBLE` as wide as the shortest printed form and of unspecified scale.
pub fn float_literal_type(value: f64) -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::Double);
    ft.set_flen(tidb_go_strconv::format_float(value, b'f', -1, 64).len() as i64);
    ft.set_decimal(-1);
    set_bin_chs_cln_flag(&mut ft);
    ft.add_flags(tidb_datatype::FieldTypeFlags::NOT_NULL);
    ft
}

/// Go `types.DefaultTypeForValue` for a `nil`: the only literal that is not
/// NOT NULL, typed `NULL`, zero wide, binary.
pub fn null_literal_type() -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::Null);
    ft.set_flen(0);
    ft.set_decimal(0);
    set_bin_chs_cln_flag(&mut ft);
    ft
}

/// Go `types.DefaultTypeForValue` for a `bool`: a one-wide, binary, NOT NULL
/// `BIGINT` that remembers it was boolean.
pub fn bool_literal_type() -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::LongLong);
    ft.set_flen(1);
    ft.set_decimal(0);
    set_bin_chs_cln_flag(&mut ft);
    ft.add_flags(
        tidb_datatype::FieldTypeFlags::NOT_NULL | tidb_datatype::FieldTypeFlags::IS_BOOLEAN,
    );
    ft
}

/// Go `types.DefaultTypeForValue` for a `BitLiteral`/`HexLiteral`: a binary
/// `VarString` three bytes wide per literal byte. Only the hex form is
/// unsigned, which is what makes `0x41 + 0` read the bytes as a number.
pub fn binary_literal_type(byte_len: usize, unsigned: bool) -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::VarString);
    ft.set_flen(byte_len as i64 * 3);
    ft.set_decimal(0);
    set_bin_chs_cln_flag(&mut ft);
    ft.add_flags(tidb_datatype::FieldTypeFlags::NOT_NULL);
    if unsigned {
        ft.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
    }
    ft
}

/// The return type Go's function class gives `name` over `args`, `None` when
/// the count or the class refuses them.
#[cfg(test)]
pub(crate) fn builtin_return_type(name: &str, args: &[crate::expression::Expression]) -> Option<FieldType> {
    crate::builtin_registry::verify_args_wrapper(name, args.len()).ok()?;
    let f = crate::builtin::funcs(name)?
        .get_function(&crate::builtin::ColumnsBuildContext(&tidb_exprctx::NoColumns), args.to_vec())
        .ok()?;
    Some(f.get_ret_tp())
}

#[cfg(test)]
#[path = "result_type_tests.rs"]
pub(crate) mod tests;

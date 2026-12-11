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

//! `pkg/expression/builtin_convert_charset.go`: the charset TRANSCODING seam.
//!
//! # Where the bytes of a non-UTF-8 string actually live
//!
//! TiDB stores and evaluates EVERY character string as UTF-8, whatever its
//! declared charset. A `CHARSET gbk` column holds the UTF-8 bytes of its
//! value tagged with a `gbk` collation; the charset constrains which
//! characters may be written (`Datum.ConvertTo` -> `GetStringWithCheck`
//! rejects an unrepresentable one with 1366) and which comparer orders them,
//! but it does NOT change the stored bytes. Captured from TiDB:
//!
//! ```text
//! INSERT INTO g1 /* VARCHAR CHARSET gbk */ VALUES ('一列')   -- accepted
//! INSERT INTO g1 VALUES ('😉')                              -- 1366
//! SELECT HEX(a), LENGTH(a), CHAR_LENGTH(a) FROM g1  ->  D2BBC1D0, 4, 2
//! SELECT HEX(a), LENGTH(a) FROM u1 /* utf8mb4 */    ->  E4B880E58897, 6
//! ```
//!
//! The `D2BBC1D0` is NOT what is stored -- it is produced at the boundary.
//! Go's `HandleBinaryLiteral` wraps a non-legacy-charset argument of a
//! "binary-aware" function (`HEX`, `LENGTH`, `ASCII`, `BIT_LENGTH`,
//! `OCTET_LENGTH`, `TO_BASE64`, the digest functions) with an implicit
//! `to_binary` call, and `to_binary` is the only place the UTF-8 -> GBK
//! transcode happens. `CAST(x AS BINARY)` is the same wrap through the
//! `funcPropAuto` arm. Everything else -- storage, comparison, `CHAR_LENGTH`,
//! `SUBSTRING`, `UPPER` -- reads the UTF-8 form untouched.
//!
//! # latin1 is deliberately NOT transcoded
//!
//! `isLegacyCharset` (utf8, utf8mb4, ascii, latin1, binary) is never wrapped,
//! and `pkg/parser/charset/encoding_latin1.go` builds `latin1` on top of
//! `encodingUTF8` with `encoding.Nop`, an always-true `IsValid`, and an
//! identity `Transform`. So TiDB's `latin1` is a byte-preserving alias for
//! UTF-8, not ISO-8859-1. Captured: `HEX()` of `'é'` in a `latin1` column is
//! `C3A9` (the UTF-8 bytes), not `E9`; a raw `0xE9` inserted into that column
//! stays `E9`; and `CONVERT('一' USING latin1)` returns the untouched
//! `E4B880`. That behavior needs no code here -- `Encoding::Latin1`'s
//! transform is already the identity -- which is why `latin1` never appears
//! in the wrap decision below.

use tidb_charset::find_encoding;
use tidb_charset::Charset;
use tidb_charset::Collation;
use tidb_charset::TransformOp;
use tidb_datatype::{Datum, FieldType};

use crate::builtin::{new_base_builtin_func_with_tp, BaseBuiltinFunc, BuildContext, FunctionClass};
use crate::expression::Expression;
use crate::scalar_function::ScalarFunction;
use crate::EvalError;
use tidb_ast::CiString;
use tidb_datatype::{EvalType, FieldTypeCode};
use tidb_proto::tipb::ScalarFuncSig;

/// Go `funcProp`: how a function's arguments meet the charset boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuncProp {
    /// The argument is passed through untouched.
    None,
    /// The result is binary-aware, so a non-legacy-charset argument is
    /// wrapped with `to_binary`.
    BinAware,
    /// The argument is wrapped with `to_binary` or `from_binary` according to
    /// the evaluated result charset.
    Auto,
}

/// Go `isLegacyCharset`: the charsets whose arguments are never wrapped,
/// because their in-memory form already IS their encoded form.
pub fn is_legacy_charset(charset: &str) -> bool {
    matches!(charset, "utf8" | "utf8mb4" | "ascii" | "latin1" | "binary")
}

/// Go `convertActionMap`, inverted into the `convertFuncsMap` lookup.
///
/// Verified 2026-09-04 against Go master
/// (`builtin_convert_charset.go:301-329`) entry by entry: 27 None, 17
/// BinAware, and 37 Auto names plus the five-entry `isLegacyCharset` set all
/// match.
///
/// The names are this crate's own lowered builtin spellings, which is why
/// `char_length`/`character_length` and the `octet_length` alias appear where
/// Go lists `ast.CharLength`/`ast.OctetLength`.
pub fn func_prop(name: &str) -> FuncProp {
    match name {
        /* args != strings */
        "bin" | "char_func" | "date_format" | "oct" | "space"
        /* only 1 string arg, no implicit conversion */
        | "char_length" | "character_length" | "from_base64" | "lcase" | "left" | "load_file"
        | "lower" | "ltrim" | "mid" | "ord" | "quote" | "repeat" | "reverse" | "right"
        | "rtrim" | "soundex" | "substr" | "substring" | "ucase" | "unhex" | "upper"
        | "weight_string" => FuncProp::None,
        /* result is binary-aware */
        "ascii" | "bit_length" | "hex" | "length" | "octet_length" | "to_base64"
        /* encrypt functions */
        | "aes_decrypt" | "decode" | "encode" | "password" | "md5" | "sha" | "sha1" | "sha2"
        | "sm3" | "compress" | "aes_encrypt" => FuncProp::BinAware,
        /* string functions */
        "concat" | "concat_ws" | "export_set" | "field" | "find_in_set" | "insert_func"
        | "instr" | "lpad" | "locate" | "make_set" | "position" | "replace" | "rpad"
        | "substring_index" | "trim" | "elt"
        /* operators */
        | "ge" | "le" | "gt" | "lt" | "eq" | "ne" | "nulleq" | "if" | "ifnull" | "in"
        | "case" | "cast"
        /* string comparing */
        | "like" | "ilike" | "strcmp"
        /* regex */
        | "regexp" | "regexp_like" | "regexp_instr" | "regexp_substr" | "regexp_replace"
        /* math */
        | "crc32" => FuncProp::Auto,
        _ => FuncProp::None,
    }
}

/// Go `tidbToBinaryFunctionClass`.
pub(crate) struct TidbToBinaryFunctionClass;

impl FunctionClass for TidbToBinaryFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        let arg_tp = crate::wrap_cast::type_of(&args[0]);
        if arg_tp.eval_type() != EvalType::String {
            return Err(EvalError::Unsupported("to_binary: unexpected argTp"));
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            INTERNAL_FUNC_TO_BINARY,
            args,
            EvalType::String,
            &[EvalType::String],
        )?;
        bf.tp = arg_tp;
        bf.tp.set_code(FieldTypeCode::VarString);
        bf.tp.set_charset_name("binary");
        bf.tp.set_collation_name("binary");
        bf.pb_code = ScalarFuncSig::ToBinary;
        Ok(bf)
    }
}

/// Go `tidbFromBinaryFunctionClass`: `tp` is the type the argument decodes
/// into.
pub(crate) struct TidbFromBinaryFunctionClass {
    tp: FieldType,
}

impl FunctionClass for TidbFromBinaryFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        if crate::wrap_cast::type_of(&args[0]).eval_type() != EvalType::String {
            return Err(EvalError::Unsupported("from_binary: unexpected argTp"));
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            INTERNAL_FUNC_FROM_BINARY,
            args,
            EvalType::String,
            &[EvalType::String],
        )?;
        bf.tp = self.tp.clone();
        bf.pb_code = ScalarFuncSig::FromBinary;
        Ok(bf)
    }
}

/// Go `InternalFuncToBinary`.
pub(crate) const INTERNAL_FUNC_TO_BINARY: &str = "to_binary";
/// Go `InternalFuncFromBinary`.
pub(crate) const INTERNAL_FUNC_FROM_BINARY: &str = "from_binary";

/// Go `BuildToBinaryFunction`: `expr` itself when the class refuses it.
pub(crate) fn build_to_binary_function(ctx: &dyn BuildContext, expr: Expression) -> Expression {
    let f = match TidbToBinaryFunctionClass.get_function(ctx, vec![expr.clone()]) {
        Ok(f) => f,
        Err(_) => return expr,
    };
    let ret_type = f.get_ret_tp();
    let mut res = Expression::ScalarFunction(ScalarFunction::from_builtin_func(
        CiString::new(INTERNAL_FUNC_TO_BINARY),
        ret_type,
        f,
    ));
    ctx.fold_constant(&mut res);
    res
}

/// Go `BuildFromBinaryFunction`: `expr` itself when the class refuses it.
pub(crate) fn build_from_binary_function(
    ctx: &dyn BuildContext,
    expr: Expression,
    tp: FieldType,
    cannot_convert_string_as_warning: bool,
) -> Expression {
    let fc = TidbFromBinaryFunctionClass { tp: tp.clone() };
    let f = match fc.get_function(ctx, vec![expr.clone()]) {
        Ok(f) => f,
        Err(_) => return expr,
    };
    let mut function =
        ScalarFunction::from_builtin_func(CiString::new(INTERNAL_FUNC_FROM_BINARY), tp, f);
    function.set_cannot_convert_string_as_warning(cannot_convert_string_as_warning);
    let mut res = Expression::ScalarFunction(function);
    ctx.fold_constant(&mut res);
    res
}

/// Go `HandleBinaryLiteral`: wraps `expr`, an argument of `func_name` whose
/// derived collation is `ec`, with `to_binary` or `from_binary`. Under an
/// `explicit_cast` a value `from_binary` cannot decode is a warning.
pub(crate) fn handle_binary_literal(
    ctx: &dyn BuildContext,
    expr: Expression,
    ec: &crate::expr_collation::ExprCollation,
    func_name: &str,
    explicit_cast: bool,
) -> Expression {
    let arg_tp = crate::wrap_cast::type_of(&expr);
    let (arg_chs, dst_chs) = (arg_tp.charset_name(), ec.charset.as_str());
    match func_prop(func_name) {
        FuncProp::None => expr,
        FuncProp::BinAware => {
            if is_legacy_charset(arg_chs) {
                return expr;
            }
            build_to_binary_function(ctx, expr)
        }
        FuncProp::Auto => {
            if arg_chs != "binary" && dst_chs == "binary" {
                if is_legacy_charset(arg_chs) {
                    return expr;
                }
                build_to_binary_function(ctx, expr)
            } else if arg_chs == "binary"
                && dst_chs != "binary"
                && arg_tp.code() != FieldTypeCode::Null
            {
                let mut ft = arg_tp.clone();
                ft.set_charset_name(&ec.charset);
                ft.set_collation_name(&ec.collation);
                build_from_binary_function(ctx, expr, ft, explicit_cast)
            } else {
                expr
            }
        }
    }
}

/// Go `builtinInternalToBinarySig`: UTF-8 in, the argument charset's own
/// encoded bytes out. An unrepresentable character is an error, not a
/// replacement -- `OpEncode` carries `opTruncateTrim`, so the caller sees
/// `ErrInvalidCharacterString`.
pub fn to_binary(value: &Datum, arg_charset: &str) -> Result<Datum, EvalError> {
    let bytes = crate::arg_eval_type::eval_string(value)?.unwrap_or_default();
    let (encoded, error) = find_encoding(arg_charset)
        .transform_owned(bytes, TransformOp::ENCODE)
        .into_parts();
    if error.is_some() {
        return Err(EvalError::Unsupported("invalid character string"));
    }
    Ok(Datum::new_bytes_datum(encoded))
}

/// [`to_binary`] driven by the datum's OWN collation rather than a static
/// argument type, for the value-only evaluator that has no field types.
pub fn to_binary_by_collation(value: &Datum) -> Result<Datum, EvalError> {
    let Some(collation) = value.collation() else {
        return Ok(value.clone());
    };
    let charset = collation.charset().name();
    if is_legacy_charset(charset) {
        return Ok(value.clone());
    }
    to_binary(value, charset)
}

/// Go `maxBytesToShow`: how much of an undecodable value the 3854 message
/// quotes.
const MAX_BYTES_TO_SHOW: usize = 6;

/// Go `builtinInternalFromBinarySig`: encoded bytes in, UTF-8 out. An
/// undecodable value is `ErrCannotConvertString`; the `from_binary` an
/// explicit CAST builds downgrades it to a warning and answers NULL under a
/// strict sql_mode, or the transform's replaced text otherwise.
pub fn from_binary(
    value: &Datum,
    target_charset: &str,
    cannot_convert_string_as_warning: bool,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    let bytes = crate::arg_eval_type::eval_string(value)?.unwrap_or_default();
    let (decoded, error) = find_encoding(target_charset)
        .transform(&bytes, TransformOp::DECODE)
        .into_parts();
    // The decoded UTF-8 is text in the target charset, not binary: a later
    // conversion to that charset (the ranger's point conversion) must not
    // decode it a second time.
    if error.is_none() {
        return Ok(retag(decoded, target_charset));
    }
    let error = tidb_dbterror::ErrClass(tidb_terror::TerrorClass::Expression)
        .new_std(3854)
        .fast_gen(
            tidb_errno::errname::ErrCannotConvertString.raw,
            &[
                tidb_mysql::errors::FormatArg::from(fmt_non_ascii_printable_char_to_hex(
                    &bytes,
                    MAX_BYTES_TO_SHOW,
                    false,
                )),
                tidb_mysql::errors::FormatArg::from("binary"),
                tidb_mysql::errors::FormatArg::from(target_charset),
            ],
        );
    if !cannot_convert_string_as_warning {
        return Err(EvalError::Conversion(error));
    }
    ctx.append_error_warning(&error.to_sql_error());
    if ctx.strict_sql_mode() {
        return Ok(Datum::Null);
    }
    Ok(retag(decoded, target_charset))
}

/// Go `util.FmtNonASCIIPrintableCharToHex`: printable ASCII as itself,
/// anything else as `\xHH`, at most `max_bytes_to_show` bytes then `...`.
/// `0x7f` is skipped unless `display_delete_character`.
fn fmt_non_ascii_printable_char_to_hex(
    bytes: &[u8],
    max_bytes_to_show: usize,
    display_delete_character: bool,
) -> String {
    let mut out = String::with_capacity(max_bytes_to_show * 2);
    for (index, &byte) in bytes.iter().enumerate() {
        if index >= max_bytes_to_show {
            out.push_str("...");
            break;
        }
        if (0x20..=0x7e).contains(&byte) {
            out.push(byte as char);
            continue;
        }
        if byte == 0x7f && !display_delete_character {
            continue;
        }
        out.push_str(&format!("\\x{byte:02X}"));
    }
    out
}

/// Go `builtinConvertSig`: `CONVERT(expr USING charset)`.
///
/// Because the in-memory form is always UTF-8, converting BETWEEN two
/// character sets does not touch the bytes at all -- it only RETAGS the
/// value, replacing any character the target cannot represent with `?`
/// (`OpReplaceNoErr`) rather than failing. Only the binary boundary really
/// transcodes. Captured: `HEX(CONVERT('一列' USING gbk))` is `D2BBC1D0`
/// because `HEX` then wraps the gbk-tagged result in `to_binary`, while
/// `HEX(CONVERT(CONVERT('一列' USING gbk) USING utf8mb4))` is `E4B880E58897`
/// -- the same untouched bytes -- and `CONVERT('😉' USING gbk)` is `'?'`.
pub fn convert_using(
    value: &Datum,
    arg_type: &FieldType,
    result_charset: &str,
) -> Result<Datum, EvalError> {
    if !tidb_charset::is_supported_encoding(result_charset) {
        return Err(EvalError::Unsupported("unknown character set"));
    }
    let bytes = crate::arg_eval_type::eval_string(value)?.unwrap_or_default();
    let arg_is_binary = arg_type.charset() == Charset::Binary;
    let result_is_binary = result_charset == "binary";
    if arg_is_binary && !result_is_binary {
        // Binary -> character set: DECODE. A failure is NULL, not an error.
        let (decoded, error) = find_encoding(result_charset)
            .transform_owned(bytes, TransformOp::DECODE_REPLACE)
            .into_parts();
        // The decoded text carries the target charset, as Go's result type
        // does, so a later SUBSTRING or LEFT counts its characters rather
        // than its UTF-8 bytes.
        return Ok(if error.is_some() {
            Datum::Null
        } else {
            retag(decoded, result_charset)
        });
    }
    if result_is_binary {
        return to_binary(value, arg_type.charset_name());
    }
    let encoding = find_encoding(result_charset);
    if encoding.is_valid(&bytes) {
        return Ok(retag(bytes, result_charset));
    }
    let (replaced, _) = encoding
        .transform(&bytes, TransformOp::REPLACE_NO_ERR)
        .into_parts();
    Ok(retag(replaced, result_charset))
}

/// Tags UTF-8 bytes with a charset's default collation, the way Go's
/// `CONVERT ... USING` result type does.
fn retag(bytes: Vec<u8>, charset: &str) -> Datum {
    let collation = Charset::from_name(charset)
        .map_or(Collation::DEFAULT, |charset| charset.default_collation());
    Datum::new_collation_string_datum(bytes, collation)
}

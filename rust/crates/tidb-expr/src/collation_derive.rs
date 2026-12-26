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

//! Expression-level collation derivation: the half of
//! `pkg/expression/collation.go` that needs the `Expression` node hierarchy.
//!
//! [`crate::expr_collation`] holds the value types (`Coercibility`,
//! `Repertoire`, `ExprCollation`, `collationInfo`) and the charset predicates;
//! this module holds `deriveCoercibilityForColumn`/`ForConstant`,
//! `inferCollation`, `CheckAndDeriveCollationFromExprs`, `deriveCollation` and
//! `illegalMixCollationErr`.
//!
//! # Why this exists
//!
//! Without it, every string comparison in the evaluator ran under one
//! hard-coded `utf8mb4_bin` PAD SPACE rule, because a `Datum` carries no
//! collation. MySQL's answer is that the collation of a comparison is a
//! property of the EXPRESSION, aggregated from its operands by coercibility --
//! so it is decided once, while the expression is built, and stamped onto the
//! function's result type. That is exactly what Go does
//! (`newBaseBuiltinFuncWithTp` -> `bf.tp.SetCollate(ec.Collation)`), and what
//! [`apply_derived_collation`] does here; the collation-aware signatures then
//! read it back with [`collation_of_node`].

use std::borrow::Cow;

use crate::expr_collation::{
    get_bin_collation, is_bin_collation, is_unicode_collation, Coercibility, CollationInfo,
    ExprCollation, Repertoire,
};
use crate::expression::Expression;
use crate::EvalError;
use tidb_datatype::{Datum, EvalType, FieldType, FieldTypeCode};
use tidb_charset::Collation;

const CHARSET_UTF8: &str = "utf8";
const CHARSET_UTF8MB4: &str = "utf8mb4";
const CHARSET_BIN: &str = "binary";
const CHARSET_ASCII: &str = "ascii";
const COLLATION_UTF8MB4: &str = "utf8mb4_bin";
const COLLATION_BIN: &str = "binary";

/// The charset/collation a string expression with no source of its own takes:
/// Go's `ctx.GetCharsetInfo()` (`@@character_set_connection` /
/// `@@collation_connection`).
///
/// Captured from TiDB: `SELECT collation(concat('a','b'))` is `utf8mb4_bin`,
/// so this tier's connection collation is `utf8mb4_bin` -- NOT MySQL 8's
/// `utf8mb4_0900_ai_ci`.
#[must_use]
pub const fn connection_charset_info() -> (&'static str, &'static str) {
    (CHARSET_UTF8MB4, COLLATION_UTF8MB4)
}

/// Borrows the node's static result type, owning only a missing-type placeholder.
fn ret_type_of(expr: &Expression) -> Cow<'_, FieldType> {
    expr.static_type()
        .map(Cow::Borrowed)
        .unwrap_or_else(|| Cow::Owned(FieldType::new(FieldTypeCode::Null)))
}

/// Go `types.IsTypeBit`.
fn is_type_bit(ft: &FieldType) -> bool {
    ft.code() == FieldTypeCode::Bit
}

/// The embedded `collationInfo` of any expression node.
pub(crate) fn collation_info_of(expr: &Expression) -> &CollationInfo {
    match expr {
        Expression::Column(c) => &c.collation,
        Expression::Constant(c) => &c.collation,
        Expression::CorrelatedColumn(c) => &c.column.collation,
        Expression::ScalarFunction(f) => &f.collation,
        // Go's promoted `Constant.collationInfo`.
        Expression::ScalarSubQuery(s) => &s.constant.collation,
    }
}

/// The embedded `collationInfo` of any expression node, mutably.
pub(crate) fn collation_info_mut(expr: &mut Expression) -> &mut CollationInfo {
    match expr {
        Expression::Column(c) => &mut c.collation,
        Expression::Constant(c) => &mut c.collation,
        Expression::CorrelatedColumn(c) => &mut c.column.collation,
        Expression::ScalarFunction(f) => &mut f.collation,
        Expression::ScalarSubQuery(s) => &mut s.constant.collation,
    }
}

/// The result type of any expression node, mutably.
pub(crate) fn ret_type_mut(expr: &mut Expression) -> Option<&mut FieldType> {
    match expr {
        Expression::Column(c) => c.ret_type.as_deref_mut(),
        Expression::Constant(c) => c.ret_type.as_deref_mut(),
        Expression::CorrelatedColumn(c) => c.column.ret_type.as_deref_mut(),
        Expression::ScalarFunction(f) => f.ret_type.as_deref_mut(),
        Expression::ScalarSubQuery(s) => s.constant.ret_type.as_deref_mut(),
    }
}

/// Go `Expression.Coercibility()`: the stored value once derived, otherwise
/// the per-node-kind default (`deriveCoercibilityForConstant` /
/// `deriveCoercibilityForColumn`).
///
/// Go's `deriveCoercibilityForScalarFunc` is a `panic` stub -- a function's
/// coercibility is always ASSIGNED while it is built (see
/// [`apply_derived_collation`]). A function node assembled by hand, outside
/// the rewriter, lands on the column rule here instead of panicking.
#[must_use]
pub fn coercibility_of(expr: &Expression) -> Coercibility {
    let info = collation_info_of(expr);
    if info.has_coercibility() {
        return info.coercibility();
    }
    let ft = ret_type_of(expr);
    if let Expression::Constant(c) = expr {
        return if c.value.is_null() {
            Coercibility::IGNORABLE
        } else if ft.eval_type() == EvalType::String {
            Coercibility::COERCIBLE
        } else {
            Coercibility::NUMERIC
        };
    }
    if ft.code() == FieldTypeCode::Null {
        Coercibility::IGNORABLE
    } else if is_type_bit(&ft) {
        Coercibility::IMPLICIT
    } else {
        match ft.eval_type() {
            EvalType::Json | EvalType::String => Coercibility::IMPLICIT,
            _ => Coercibility::NUMERIC,
        }
    }
}

/// Evaluates the three `builtin_info.go` functions whose result is the
/// argument expression's static metadata, never its row value.
///
/// Go calls `GetType(ctx).GetCharset()/GetCollate()` and `Coercibility()` on
/// the expression node itself. Keeping the three reads together prevents the
/// AST and chunk evaluators from drifting into value-based approximations.
pub(crate) fn info_metadata_value(name: &str, arg: &Expression) -> Option<Datum> {
    let field_type = ret_type_of(arg);
    match name {
        "charset" => Some(Datum::new_string_datum(
            field_type.charset_name().as_bytes().to_vec(),
        )),
        "collation" => Some(Datum::new_string_datum(
            field_type.collation_name().as_bytes().to_vec(),
        )),
        "coercibility" => Some(Datum::Int(i64::from(coercibility_of(arg).0))),
        _ => None,
    }
}

/// Go `initConstantRepertoire` (`pkg/planner/core/expression_rewriter.go`):
/// a literal is ASCII unless it is a string holding a byte >= 0x80.
pub fn init_constant_repertoire(c: &mut crate::constant::Constant) {
    c.collation.set_repertoire(Repertoire::ASCII);
    if c.ret_type.as_deref().is_some_and(|tp| tp.eval_type() == EvalType::String)
        && c.value.go_bytes().iter().any(|b| *b >= 0x80)
    {
        c.collation.set_repertoire(Repertoire::UNICODE);
    }
}

/// Go `Expression.Repertoire()`: a constant's is the one stored on it
/// (`initConstantRepertoire` for a literal, the folded function's for a
/// fold); a column's stored non-zero value wins over its charset's.
#[must_use]
pub fn repertoire_of(expr: &Expression) -> Repertoire {
    let info = collation_info_of(expr);
    if info.repertoire() != Repertoire::default() || matches!(expr, Expression::Constant(_)) {
        return info.repertoire();
    }
    let ft = ret_type_of(expr);
    match ft.eval_type() {
        EvalType::Json => Repertoire::UNICODE,
        EvalType::String => {
            if ft.charset_name().eq_ignore_ascii_case(CHARSET_ASCII) {
                Repertoire::ASCII
            } else {
                Repertoire::UNICODE
            }
        }
        _ => Repertoire::ASCII,
    }
}

/// The charset and collation an expression contributes to aggregation.
///
/// Go reads `arg.GetType(ctx).GetCharset()/GetCollate()` but SUBSTITUTES
/// `utf8mb4`/`utf8mb4_bin` for a JSON argument and `binary`/`binary` for a BIT
/// one, so neither drags its storage charset into the result.
fn arg_charset_collation(expr: &Expression) -> (tidb_charset::CharsetName, tidb_charset::CharsetName) {
    use tidb_charset::CharsetName;
    let ft = ret_type_of(expr);
    if ft.eval_type() == EvalType::Json {
        return (CharsetName::from(CHARSET_UTF8MB4), CharsetName::from(COLLATION_UTF8MB4));
    }
    if is_type_bit(&ft) {
        return (CharsetName::from(CHARSET_BIN), CharsetName::from(COLLATION_BIN));
    }
    (CharsetName::from(ft.charset_name()), CharsetName::from(ft.collation_name()))
}

/// Go `GetDisplayName`: the spelling a user sees in an error. This crate's
/// rewriter names comparisons `eq`/`ne`/`lt`/..., which MySQL prints as the
/// operator itself.
fn display_name(func_name: &str) -> &str {
    match func_name {
        "eq" => "=",
        "ne" => "!=",
        "lt" => "<",
        "le" => "<=",
        "gt" => ">",
        "ge" => ">=",
        "nulleq" => "<=>",
        "istrue" => "IS TRUE",
        other => other,
    }
}

/// Go `illegalMixCollationErr`: 1267 for two arguments, 1270 for three, 1271 for
/// any other arity.
///
/// Captured from TiDB, byte for byte:
/// `[expression:1267]Illegal mix of collations (utf8mb4_general_ci,EXPLICIT)
/// and (utf8mb4_unicode_ci,EXPLICIT) for operation '='`, and
/// `[expression:1271]Illegal mix of collations for operation 'concat_ws'`.
#[must_use]
pub fn illegal_mix_collation_err(func_name: &str, args: &[Expression]) -> EvalError {
    let display = display_name(func_name);
    let part = |e: &Expression| {
        format!(
            "({},{})",
            ret_type_of(e).collation_name(),
            coercibility_of(e).name()
        )
    };
    match args.len() {
        2 => EvalError::IllegalMixCollation(format!(
            "Illegal mix of collations {} and {} for operation '{display}'",
            part(&args[0]),
            part(&args[1])
        )),
        3 => EvalError::IllegalMix3Collation(format!(
            "Illegal mix of collations {}, {}, {} for operation '{display}'",
            part(&args[0]),
            part(&args[1]),
            part(&args[2])
        )),
        _ => EvalError::IllegalMixCollationGeneric(format!(
            "Illegal mix of collations for operation '{display}'"
        )),
    }
}

/// Go `inferCollation`: aggregates the arguments' collations left to right,
/// `agg(a, b, c) := agg(agg(a, b), c)`. `None` is the illegal mix the callers
/// turn into 1267/1271.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn infer_collation(exprs: &[Expression]) -> Option<ExprCollation> {
    let Some(first) = exprs.first() else {
        // Go returns the server default with IGNORABLE coercibility.
        return Some(ExprCollation {
            coer: Coercibility::IGNORABLE,
            repe: Repertoire::UNICODE,
            charset: tidb_charset::CharsetName::from(CHARSET_UTF8MB4),
            collation: tidb_charset::CharsetName::from(COLLATION_UTF8MB4),
        });
    };

    let mut repertoire = repertoire_of(first);
    let mut coercibility = coercibility_of(first);
    let (mut dst_charset, mut dst_collation) = arg_charset_collation(first);
    let mut unknown_cs = false;

    for arg in &exprs[1..] {
        let (arg_charset, arg_collation) = arg_charset_collation(arg);
        let arg_coer = coercibility_of(arg);
        let arg_repe = repertoire_of(arg);
        let merge = |r: Repertoire| Repertoire(r.0 | arg_repe.0);

        // A binary-charset operand is compatible with everything, and wins a
        // coercibility tie because `binary` has more precedence.
        if dst_collation == COLLATION_BIN || arg_collation == COLLATION_BIN {
            if coercibility > arg_coer
                || (coercibility == arg_coer && arg_collation == COLLATION_BIN)
            {
                coercibility = arg_coer;
                dst_charset = arg_charset;
                dst_collation = arg_collation;
            }
            repertoire = merge(repertoire);
            continue;
        }

        if dst_charset != arg_charset {
            // A conversion is allowed only when it cannot lose data.
            let mut take_arg = false;
            let converted = if coercibility < arg_coer {
                arg_repe == Repertoire::ASCII
                    || arg_coer >= Coercibility::SYSCONST
                    || is_unicode_collation(&dst_charset)
            } else if coercibility == arg_coer {
                if (is_unicode_collation(&dst_charset) && !is_unicode_collation(&arg_charset))
                    || (dst_charset == CHARSET_UTF8MB4 && arg_charset == CHARSET_UTF8)
                {
                    true
                } else if (is_unicode_collation(&arg_charset)
                    && !is_unicode_collation(&dst_charset))
                    || (arg_charset == CHARSET_UTF8MB4 && dst_charset == CHARSET_UTF8)
                    // Go's third same-coercibility case: an ASCII-repertoire
                    // accumulator yields to a non-ASCII argument. It reaches
                    // the same conclusion as the two above -- adopt the
                    // argument's charset -- so they share one arm here.
                    || (repertoire == Repertoire::ASCII && arg_repe != Repertoire::ASCII)
                {
                    take_arg = true;
                    true
                } else {
                    repertoire != Repertoire::ASCII && arg_repe == Repertoire::ASCII
                }
            } else {
                take_arg = repertoire == Repertoire::ASCII
                    || coercibility >= Coercibility::SYSCONST
                    || is_unicode_collation(&arg_charset);
                take_arg
            };
            if converted {
                if take_arg {
                    coercibility = arg_coer;
                    dst_charset = arg_charset;
                    dst_collation = arg_collation;
                }
                repertoire = merge(repertoire);
                continue;
            }
            // Cannot apply conversion: wait for an explicit COLLATE clause.
            repertoire = merge(repertoire);
            coercibility = Coercibility::NONE;
            dst_charset = tidb_charset::CharsetName::from(CHARSET_BIN);
            dst_collation = tidb_charset::CharsetName::from(COLLATION_BIN);
            unknown_cs = true;
        } else {
            // Same charset: the lower coercibility wins; a tie between two
            // different non-`_bin` collations is an unresolved mix.
            if coercibility == arg_coer {
                if dst_collation == arg_collation {
                    // Identical: nothing to resolve.
                } else if coercibility == Coercibility::EXPLICIT {
                    return None;
                } else if is_bin_collation(&dst_collation) {
                    // The `_bin` side already wins.
                } else if is_bin_collation(&arg_collation) {
                    dst_charset = arg_charset;
                    dst_collation = arg_collation;
                } else {
                    coercibility = Coercibility::NONE;
                    dst_collation = tidb_charset::CharsetName::from(get_bin_collation(&arg_charset));
                    dst_charset = arg_charset;
                }
            } else if coercibility > arg_coer {
                coercibility = arg_coer;
                dst_charset = arg_charset;
                dst_collation = arg_collation;
            }
            repertoire = merge(repertoire);
        }
    }

    if unknown_cs && coercibility != Coercibility::EXPLICIT {
        return None;
    }

    Some(ExprCollation {
        coer: coercibility,
        repe: repertoire,
        charset: tidb_charset::CharsetName::from(dst_charset),
        collation: tidb_charset::CharsetName::from(dst_collation),
    })
}

/// Go `CheckAndDeriveCollationFromExprs`.
pub fn check_and_derive_collation_from_exprs(
    func_name: &str,
    eval_type: EvalType,
    args: &[Expression],
) -> Result<ExprCollation, EvalError> {
    check_and_derive_collation_from_exprs_with_connection(
        func_name,
        eval_type,
        args,
        connection_charset_info(),
    )
}

pub(crate) fn check_and_derive_collation_from_exprs_with_connection(
    func_name: &str,
    eval_type: EvalType,
    args: &[Expression],
    connection: (&str, &str),
) -> Result<ExprCollation, EvalError> {
    let Some(mut ec) = infer_collation(args) else {
        return Err(illegal_mix_collation_err(func_name, args));
    };
    if eval_type != EvalType::String && ec.coer == Coercibility::NONE {
        return Err(illegal_mix_collation_err(func_name, args));
    }
    if eval_type == EvalType::String && ec.coer == Coercibility::NUMERIC {
        let (chs, coll) = connection;
        ec.charset = tidb_charset::CharsetName::from(chs);
        ec.collation = tidb_charset::CharsetName::from(coll);
        ec.coer = Coercibility::COERCIBLE;
        ec.repe = Repertoire::ASCII;
    }
    if !safe_convert(&ec, args) {
        return Err(illegal_mix_collation_err(func_name, args));
    }
    Ok(fix_string_type_for_max_length(func_name, args, ec))
}

/// Go `safeConvert`: every argument outside the derived charset must be
/// representable in it. A constant is checked by its value (`'ㅂ'` has no
/// GBK form, so `CONCAT('ㅂ', x COLLATE gbk_bin)` is an illegal mix); any
/// other non-ASCII, non-binary argument only converts into a Unicode or
/// binary charset.
fn safe_convert(ec: &ExprCollation, args: &[Expression]) -> bool {
    let encoding = tidb_charset::find_encoding_take_utf8_as_noop(&ec.charset);
    for arg in args {
        let field_type = ret_type_of(arg);
        if ec.charset == field_type.charset_name() {
            continue;
        }
        let is_binary_str = field_type.collation_name() == COLLATION_BIN
            && matches!(field_type.eval_type(), EvalType::String)
            && !field_type.is_hybrid();
        if repertoire_of(arg) == Repertoire::ASCII || is_binary_str {
            continue;
        }
        if let Expression::Constant(constant) = arg {
            match constant.literal_value() {
                Some(value) if value.is_null() => {}
                Some(value) => match value.as_raw_bytes() {
                    Some(bytes) if !encoding.is_valid(bytes) => return false,
                    _ => {}
                },
                None => {}
            }
        } else if field_type.collation_name() != COLLATION_BIN
            && ec.charset != CHARSET_BIN
            && !crate::expr_collation::is_unicode_collation(&ec.charset)
        {
            return false;
        }
    }
    true
}

/// Go `fixStringTypeForMaxLength`: a JSON argument has a huge maximum length,
/// which in MySQL turns these string results into LONGBLOB, so the derived
/// collation becomes its charset's `_bin` one (`collate.ConvertAndGetBinCollation`).
/// `args` are the arguments [`derive_collation`] aggregated, not the call's.
fn fix_string_type_for_max_length(
    func_name: &str,
    args: &[Expression],
    mut ec: ExprCollation,
) -> ExprCollation {
    let is_json = |index: usize| {
        args.get(index)
            .is_some_and(|arg| ret_type_of(arg).eval_type() == EvalType::Json)
    };
    let should_change_to_bin = match func_name {
        "reverse" | "lower" | "upper" | "substring_index" | "trim" | "ltrim_with"
        | "rtrim_with" | "quote" | "insert_func" | "substr" | "repeat" | "replace" => is_json(0),
        "concat" | "concat_ws" | "elt" | "make_set" => (0..args.len()).any(is_json),
        "export_set" => {
            (args.len() >= 2 && (is_json(0) || is_json(1))) || (args.len() >= 3 && is_json(2))
        }
        _ => false,
    };
    if should_change_to_bin {
        ec.collation = tidb_charset::CharsetName::from(match &*ec.collation {
            "utf8_general_ci" | "utf8_unicode_ci" => "utf8_bin",
            "utf8mb4_general_ci" | "utf8mb4_unicode_ci" | "utf8mb4_0900_ai_ci" => "utf8mb4_bin",
            "gbk_chinese_ci" => "gbk_bin",
            "gb18030_chinese_ci" => "gb18030_bin",
            other => other,
        }
        );
    }
    ec
}

/// Go `deriveCollation`: which arguments a function aggregates, and what the
/// result's own coercibility/repertoire become.
///
/// `func_name` is this crate's rewriter spelling (`eq`, `lt`, `like`, ...),
/// which maps 1:1 onto Go's `ast.EQ`/`ast.LT`/`ast.Like` constants.
///
/// The JSON-returning family beyond `json_pretty`/`json_quote` remains
/// deferred. Every unlisted name lands in the same default arm Go uses.
#[allow(clippy::too_many_lines)]
pub fn derive_collation(
    func_name: &str,
    args: &[Expression],
    ret_type: EvalType,
) -> Result<ExprCollation, EvalError> {
    derive_collation_with_connection(func_name, args, ret_type, connection_charset_info())
}

/// [`derive_collation`] under the statement's connection charset/collation,
/// for a caller that has no declared argument types: the ones Go's function
/// class would declare are read off the arguments.
pub fn derive_collation_with_connection(
    func_name: &str,
    args: &[Expression],
    ret_type: EvalType,
    connection: (&str, &str),
) -> Result<ExprCollation, EvalError> {
    let string_if = |string: bool| if string { EvalType::String } else { EvalType::Int };
    let arg_tps: Vec<EvalType> = match func_name {
        // `fieldFunctionClass` declares `ETString` only when `isAllString`.
        "field" => {
            let all_string = args
                .iter()
                .all(|arg| ret_type_of(arg).eval_type() == EvalType::String);
            vec![string_if(all_string); args.len()]
        }
        // `GetAccurateCmpType` is a string comparison when both operands are.
        "ge" | "le" | "gt" | "lt" | "eq" | "ne" | "nulleq" if args.len() == 2 => {
            vec![string_if(compare_is_string(args)); 2]
        }
        // `strcmpFunctionClass` declares `ETString, ETString` whatever it is
        // handed, so `STRCMP(123, '123 ')` still aggregates a collation.
        "strcmp" => vec![EvalType::String; args.len()],
        // `caseWhenFunctionClass` declares every value slot in the result type.
        "case" => vec![ret_type; args.len()],
        _ => Vec::new(),
    };
    derive_collation_with_arg_tps(func_name, args, ret_type, &arg_tps, connection)
}

/// Go `deriveCollation(ctx, funcName, args, retType, argTps...)`.
#[allow(clippy::too_many_lines)]
pub(crate) fn derive_collation_with_arg_tps(
    func_name: &str,
    args: &[Expression],
    ret_type: EvalType,
    arg_tps: &[EvalType],
    connection: (&str, &str),
) -> Result<ExprCollation, EvalError> {
    match func_name {
        // Aggregate over ALL arguments, string in / string out.
        "concat" | "concat_ws" | "lower" | "lcase" | "reverse" | "upper" | "ucase" | "quote"
        | "soundex" | "coalesce" | "greatest" | "least" => {
            check_and_derive_collation_from_exprs_with_connection(
                func_name, ret_type, args, connection,
            )
        }
        // Only the first argument decides. `ltrim_with`/`rtrim_with` are
        // `TRIM(LEADING|TRAILING r FROM s)`, Go's `ast.Trim` with a direction.
        "left" | "right" | "repeat" | "trim" | "ltrim" | "rtrim" | "ltrim_with" | "rtrim_with"
        | "substr" | "substring" | "mid" | "substring_index" | "replace" | "translate"
        | "mask_full" | "mask_null"
            if !args.is_empty() =>
        {
            check_and_derive_collation_from_exprs_with_connection(
                func_name,
                ret_type,
                &args[..1],
                connection,
            )
        }
        // `INSERT(str, pos, len, newstr)` and `MASK_PARTIAL`: arguments 0
        // and 3.
        "insert_func" | "mask_partial" if args.len() == 4 => check_and_derive_collation_from_exprs_with_connection(
            func_name,
            ret_type,
            &[args[0].clone(), args[3].clone()],
            connection,
        ),
        // `LPAD(str, len, padstr)` / `RPAD`: arguments 0 and 2.
        "lpad" | "rpad" if args.len() == 3 => {
            check_and_derive_collation_from_exprs_with_connection(
                func_name,
                ret_type,
                &[args[0].clone(), args[2].clone()],
                connection,
            )
        }
        // `ELT`/`EXPORT_SET`/`MAKE_SET`: every argument but the first.
        "elt" | "export_set" | "make_set" if !args.is_empty() => {
            check_and_derive_collation_from_exprs_with_connection(
                func_name,
                ret_type,
                &args[1..],
                connection,
            )
        }
        // Int-returning, but the comparison itself needs a collation.
        "find_in_set" | "regexp" => check_and_derive_collation_from_exprs_with_connection(
            func_name,
            EvalType::Int,
            args,
            connection,
        ),
        // `FIELD(needle, a, b, ...)` aggregates over EVERY argument when the
        // declared argument type is string.
        "field" if !args.is_empty() => {
            if arg_tps.first() == Some(&EvalType::String) {
                return check_and_derive_collation_from_exprs_with_connection(
                    func_name, ret_type, args, connection,
                );
            }
            Ok(default_collation(ret_type, connection))
        }
        // `REGEXP_REPLACE(expr, pat, repl, ...)`: the first three arguments.
        "regexp_replace" if args.len() >= 3 => {
            check_and_derive_collation_from_exprs_with_connection(
                func_name,
                ret_type,
                &args[..3],
                connection,
            )
        }
        "locate" | "instr" | "position" | "regexp_substr" if args.len() >= 2 =>
        {
            check_and_derive_collation_from_exprs_with_connection(
                func_name,
                ret_type,
                &args[..2],
                connection,
            )
        }
        // Comparison: aggregate when the declared argument type is string,
        // then report the RESULT as a NUMERIC/ASCII int (the aggregated
        // collation stays on the result type, which is where the comparer
        // reads it from).
        "ge" | "le" | "gt" | "lt" | "eq" | "ne" | "nulleq" | "strcmp" => {
            if arg_tps.first() == Some(&EvalType::String) {
                let mut ec = check_and_derive_collation_from_exprs_with_connection(
                    func_name,
                    EvalType::Int,
                    args,
                    connection,
                )?;
                ec.coer = Coercibility::NUMERIC;
                ec.repe = Repertoire::ASCII;
                return Ok(ec);
            }
            Ok(default_collation(ret_type, connection))
        }
        // Go's CASE signature declares every value slot in the merged result
        // domain. Only those slots participate in string collation aggregation.
        "case" if args.len() >= 2 && arg_tps.get(1) == Some(&EvalType::String) => {
            let values = args
                .iter()
                .enumerate()
                .filter(|(index, _)| index % 2 == 1 || index + 1 == args.len())
                .map(|(_, arg)| arg.clone())
                .collect::<Vec<_>>();
            check_and_derive_collation_from_exprs_with_connection(
                func_name, ret_type, &values, connection,
            )
        }
        // `IF(cond, a, b)` aggregates the two branches; `IFNULL(a, b)` both.
        "if" if args.len() == 3 => check_and_derive_collation_from_exprs_with_connection(
            func_name,
            ret_type,
            &[args[1].clone(), args[2].clone()],
            connection,
        ),
        "ifnull" if args.len() == 2 => check_and_derive_collation_from_exprs_with_connection(
            func_name, ret_type, args, connection,
        ),
        "like" | "ilike" | "regexp_like" | "regexp_instr" if args.len() >= 2 => {
            let mut ec = check_and_derive_collation_from_exprs_with_connection(
                func_name,
                EvalType::Int,
                &args[..2],
                connection,
            )?;
            ec.coer = Coercibility::NUMERIC;
            ec.repe = Repertoire::ASCII;
            Ok(ec)
        }
        "date_format" | "time_format" if args.len() == 2 => {
            let (charset, collation) = connection;
            Ok(ExprCollation {
                coer: coercibility_of(&args[1]),
                repe: repertoire_of(&args[1]),
                charset: tidb_charset::CharsetName::from(charset),
                collation: tidb_charset::CharsetName::from(collation),
            })
        }
        "cast" if args.len() == 1 => {
            // Go preserves the argument's coercibility and repertoire here;
            // generic string aggregation would turn NUMERIC into COERCIBLE.
            let argument_type = ret_type_of(&args[0]);
            let (charset, collation) = if ret_type == EvalType::String {
                connection
            } else {
                (argument_type.charset_name(), argument_type.collation_name())
            };
            Ok(ExprCollation {
                coer: coercibility_of(&args[0]),
                repe: repertoire_of(&args[0]),
                charset: tidb_charset::CharsetName::from(charset),
                collation: tidb_charset::CharsetName::from(collation),
            })
        }
        "in" if !args.is_empty() => {
            if ret_type_of(&args[0]).eval_type() == EvalType::String {
                return check_and_derive_collation_from_exprs_with_connection(
                    func_name,
                    EvalType::Int,
                    args,
                    connection,
                );
            }
            Ok(default_collation(ret_type, connection))
        }
        // Go `ast.Database, ast.User, ast.CurrentUser, ast.Version, ...`: a
        // system constant. `schema`, `session_user` and `system_user` are not
        // in Go's list.
        "database"
        | "user"
        | "current_user"
        | "version"
        | "version_with_update"
        | "current_role"
        | "tidb_version"
        | "current_resource_group" => Ok(ExprCollation {
            coer: Coercibility::SYSCONST,
            repe: Repertoire::UNICODE,
            charset: tidb_charset::CharsetName::from(CHARSET_UTF8MB4),
            collation: tidb_charset::CharsetName::from(COLLATION_UTF8MB4),
        }),
        // Pure-ASCII producers: the connection charset with ASCII repertoire.
        "format" | "space" | "to_base64" | "uuid" | "hex" | "md5" | "sha" | "sha2"
        | "sm3" => {
            let (chs, coll) = connection;
            Ok(ExprCollation {
                coer: Coercibility::COERCIBLE,
                repe: Repertoire::ASCII,
                charset: tidb_charset::CharsetName::from(chs),
                collation: tidb_charset::CharsetName::from(coll),
            })
        }
        // JSON functions always return utf8mb4/utf8mb4_bin.
        "json_pretty" | "json_quote" => Ok(ExprCollation {
            coer: Coercibility::COERCIBLE,
            repe: Repertoire::UNICODE,
            charset: tidb_charset::CharsetName::from(CHARSET_UTF8MB4),
            collation: tidb_charset::CharsetName::from(COLLATION_UTF8MB4),
        }),
        _ => Ok(default_collation(ret_type, connection)),
    }
}

/// Go `deriveCollation`'s default arm: `binary`/NUMERIC/ASCII for a
/// non-string result, the connection charset for a string one.
fn default_collation(ret_type: EvalType, connection: (&str, &str)) -> ExprCollation {
    let mut ec = ExprCollation {
        coer: Coercibility::NUMERIC,
        repe: Repertoire::ASCII,
        charset: tidb_charset::CharsetName::from(CHARSET_BIN),
        collation: tidb_charset::CharsetName::from(COLLATION_BIN),
    };
    if ret_type == EvalType::String {
        let (chs, coll) = connection;
        ec.charset = tidb_charset::CharsetName::from(chs);
        ec.collation = tidb_charset::CharsetName::from(coll);
        ec.coer = Coercibility::COERCIBLE;
        if ec.charset != CHARSET_ASCII {
            ec.repe = Repertoire::UNICODE;
        }
    }
    ec
}

/// Go `getBaseCmpType`'s question in the one form `deriveCollation` asks it:
/// is this a STRING comparison? Both operands must be string-typed -- a string
/// compared with a number promotes to REAL and consults no collation, matching
/// `builtin_compare.go`.
fn compare_is_string(args: &[Expression]) -> bool {
    ret_type_of(&args[0]).eval_type() == EvalType::String
        && ret_type_of(&args[1]).eval_type() == EvalType::String
}

/// Writes a derived [`ExprCollation`] onto a freshly built node.
///
/// Go's `newBaseBuiltinFuncWithTp` sets the function's own coercibility and
/// repertoire AND stamps the charset/collation onto its RESULT TYPE -- which
/// is where every collation-aware signature (`builtinCompareStringSig`,
/// `builtinLikeSig`, `builtinLocate*Sig`, ...) reads its collator from. Both
/// halves matter: the first feeds an enclosing function's aggregation, the
/// second feeds this function's own evaluation.
pub fn apply_derived_collation(expr: &mut Expression, ec: &ExprCollation) {
    // Go keeps the derivation in the function's `collationInfo`; the result
    // type takes it only when the result is a string
    // (`newReturnFieldTypeForBaseBuiltinFunc`), and every other result of a
    // builtin is the binary charset -- `INSTR(gbk_col, ...)` is an integer
    // whose charset is `binary`, so `HEX` over it transcodes nothing. An
    // ARRAY result carries the ELEMENT's charset (`CAST(j AS CHAR(2) ARRAY)`
    // counts characters), and a JSON result keeps the type its class built.
    let is_function = matches!(expr, Expression::ScalarFunction(_));
    if let Some(ft) = ret_type_mut(expr).filter(|ft| !ft.is_array()) {
        match ft.eval_type() {
            EvalType::String => {
                ft.set_charset_name(ec.charset.clone());
                ft.set_collation_name(ec.collation.clone());
            }
            EvalType::Json if is_function => {}
            _ if is_function => {
                ft.set_charset_name("binary");
                ft.set_collation_name("binary");
            }
            _ => {
                ft.set_charset_name(ec.charset.clone());
                ft.set_collation_name(ec.collation.clone());
            }
        }
    }
    let info = collation_info_mut(expr);
    info.set_coercibility(ec.coer);
    info.set_repertoire(ec.repe);
    info.set_charset_and_collation(&ec.charset, &ec.collation);
}

/// The collation a collation-aware signature must run under: the one the
/// derivation stamped on this node's result type.
///
/// An unknown or empty collation name falls back to `utf8mb4_bin`, this tier's
/// connection collation -- the value the pre-derivation code hard-coded.
#[must_use]
pub fn collation_of_node(expr: &Expression) -> Collation {
    Collation::from_name(ret_type_of(expr).collation_name()).unwrap_or(Collation::Utf8Mb4Bin)
}

/// Go `Expression.CharsetAndCollation()`'s collation: a function's own
/// derivation (its `collationInfo`), which a non-string result does not
/// carry on its type, and the result type's collation for any other node --
/// what the ranger checks a comparison's compatibility with.
#[must_use]
pub fn derived_collation_of(expr: &Expression) -> Collation {
    match expr {
        Expression::ScalarFunction(function) => function.derived_collation(),
        _ => collation_of_node(expr),
    }
}

/// Go `FoldConstant`'s epilogue (`constant_fold.go:40`): whatever folding
/// replaced `original` with -- its value, or the branch a constant IF, IFNULL
/// or CASE condition picked -- keeps the original's coercibility, charset,
/// collation and repertoire. `IF(true, 'x', 'y' COLLATE utf8mb4_unicode_ci)`
/// folds to 'x' and still reports utf8mb4_unicode_ci.
pub fn keep_collation_after_fold(original: &Expression, folded: &mut Expression) {
    let coercibility = coercibility_of(original);
    let repertoire = repertoire_of(original);
    let original_type = ret_type_of(original);
    let (charset, collation) = (
        original_type.charset_name().to_owned(),
        original_type.collation_name().to_owned(),
    );
    if let Some(field_type) = ret_type_mut(folded) {
        field_type.set_charset_name(charset);
        field_type.set_collation_name(collation);
    }
    let info = collation_info_mut(folded);
    info.set_coercibility(coercibility);
    info.set_repertoire(repertoire);
}

/// Go `Expression.SetCoercibility`: overrides only the coercibility, as
/// `castCollationForIn` does for the casts it builds.
pub fn set_coercibility(expr: &mut Expression, coercibility: Coercibility) {
    collation_info_mut(expr).set_coercibility(coercibility);
}

/// Go `Expression.SetRepertoire`.
pub fn set_repertoire(expr: &mut Expression, repertoire: Repertoire) {
    collation_info_mut(expr).set_repertoire(repertoire);
}

/// Marks an expression as carrying an EXPLICIT `COLLATE` clause.
///
/// Go's `expression_rewriter` `case *ast.SetCollationExpr` writes the
/// collation onto the argument's own result type and raises its coercibility
/// to EXPLICIT. (Go wraps a COLUMN in a cast first, because a column's
/// `RetType` is shared plan metadata; here every node is owned by exactly one
/// expression tree, so the write cannot alias.)
pub fn set_explicit_collation(expr: &mut Expression, collation: Collation) {
    let charset = charset_of_collation(collation);
    if let Some(ft) = ret_type_mut(expr) {
        ft.set_charset_name(charset);
        ft.set_collation_name(collation.name());
    }
    let info = collation_info_mut(expr);
    info.set_coercibility(Coercibility::EXPLICIT);
    info.set_charset_and_collation(charset, collation.name());
    info.set_explicit_charset(true);
}

/// The charset a collation belongs to (Go `charset.GetCollationByName().CharsetName`).
#[must_use]
pub fn charset_of_collation(collation: Collation) -> &'static str {
    match collation {
        Collation::Binary => "binary",
        Collation::AsciiBin => "ascii",
        Collation::Latin1Bin => "latin1",
        Collation::Utf8Bin | Collation::Utf8GeneralCi | Collation::Utf8UnicodeCi => CHARSET_UTF8,
        Collation::GbkBin | Collation::GbkChineseCi => "gbk",
        Collation::Gb18030Bin | Collation::Gb18030ChineseCi => "gb18030",
        _ => CHARSET_UTF8MB4,
    }
}

/// Whether `collation` may follow `COLLATE` on a value of `charset` -- Go's
/// `charset.GetCollationByName` + `CheckCollation` pair, whose failure is 1253.
///
/// Captured from TiDB: `SELECT 'a' COLLATE latin1_bin` fails with
/// `[ddl:1253]COLLATION 'latin1_bin' is not valid for CHARACTER SET 'utf8mb4'`,
/// because a bare string literal is `utf8mb4`.
#[must_use]
pub fn collation_matches_charset(collation: Collation, charset: &str) -> bool {
    charset.eq_ignore_ascii_case(charset_of_collation(collation))
}

#[cfg(test)]
mod display_name_source_tests {
    use super::display_name;

    /// Go `TestDisplayName`: operator-backed function classes expose their
    /// SQL spelling in user-visible errors; ordinary and unknown names pass
    /// through unchanged.
    #[test]
    fn test_display_name() {
        for (name, expected) in [
            ("eq", "="),
            ("nulleq", "<=>"),
            ("istrue", "IS TRUE"),
            ("abs", "abs"),
            ("other_unknown_func", "other_unknown_func"),
        ] {
            assert_eq!(display_name(name), expected, "{name}");
        }
    }
}

#[cfg(test)]
#[path = "collation_derive_go_tests.rs"]
mod go_tests;

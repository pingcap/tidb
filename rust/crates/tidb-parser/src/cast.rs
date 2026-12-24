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
// See the License for the specific language governing permissions and
// limitations under the License.

//! `CAST(expr AS type)` / `CONVERT(expr, type)` / `CONVERT(expr USING
//! charset)` — see [`tidb_ast::Expr::Cast`]'s own doc for why the first two
//! share one AST node. The target-type grammar (`parse_cast_type`) is a
//! narrower, MySQL-specific subset of [`crate::ddl`]'s own column-type
//! grammar (confirmed via `godump restore`, not assumed identical): plain
//! `INT`/`INTEGER`/`REAL`/`BOOL`/`BOOLEAN`/`NCHAR` are all genuine
//! `ParseError`s here even though they're valid column types, while `REAL`
//! (accepted, a bare synonym for `DOUBLE`) and the `SIGNED`/`UNSIGNED`
//! integer-reinterpretation targets exist ONLY here, never as a column
//! type.

use tidb_ast::{CastExpr, CastStyle, CastType, Expr};
use tidb_lexer::kw;
use tidb_charset::known_charset_name;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// `CAST(expr AS type)`.
    pub(crate) fn parse_cast(&mut self) -> PResult<Expr> {
        self.advance(); // CAST
        self.expect_op("(")?;
        let expr = self.parse_expr(prec::NONE)?;
        self.expect_kw(kw::AS)?;
        let cast_type = self.parse_cast_type()?;
        let array = self.parse_array_suffix();
        self.expect_op(")")?;
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(expr),
            cast_type,
            style: CastStyle::Cast,
            array,
        }))
    }

    /// `CONVERT(expr, type)` (identical semantics to `CAST(expr AS type)`,
    /// just a different concrete syntax — see [`tidb_ast::Expr::Cast`]'s
    /// own doc) or `CONVERT(expr USING charset)` (a genuinely different
    /// operation, a charset conversion — see [`tidb_ast::Expr::ConvertUsing`]).
    pub(crate) fn parse_convert(&mut self) -> PResult<Expr> {
        self.advance(); // CONVERT
        self.expect_op("(")?;
        let expr = self.parse_expr(prec::NONE)?;
        if self.is_kw(kw::USING) {
            self.advance();
            let raw = self.parse_using_charset_name()?;
            // Go `parseConvertFunc`: a name `charset.GetCharsetInfo` cannot
            // resolve is `ErrUnknownCharacterSet` (`[parser:1115]`) naming
            // the token, not a positional syntax error.
            let charset = known_charset_name(&raw)
                .ok_or_else(|| {
                    self.err_coded(
                        &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                        &format!("Unknown character set: '{raw}'"),
                    )
                })?
                .to_string();
            self.expect_op(")")?;
            return Ok(Expr::ConvertUsing {
                expr: Box::new(expr),
                charset,
            });
        }
        self.expect_op(",")?;
        let cast_type = self.parse_cast_type()?;
        let array = self.parse_array_suffix();
        self.expect_op(")")?;
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(expr),
            cast_type,
            style: CastStyle::Convert,
            array,
        }))
    }

    /// `BINARY expr` — a bare prefix operator, THE SAME operation as
    /// `CAST(expr AS BINARY)` under a third concrete syntax (see
    /// [`CastStyle::BinaryOperator`]'s own doc). Binds at `precUnary`, the
    /// SAME tight precedence `Parser::unary`'s own `+`/`-`/`~`/`!` already
    /// use (confirmed via `godump restore`: `BINARY -a` restores as
    /// `BINARY -\`a\``, wrapping the whole unary-minus expression).
    pub(crate) fn parse_binary_operator(&mut self) -> PResult<Expr> {
        self.advance(); // BINARY
        let expr = self.parse_expr(prec::UNARY)?;
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(expr),
            cast_type: CastType::Binary { len: None },
            style: CastStyle::BinaryOperator,
            array: false,
        }))
    }

    /// `JSON_SUM_CRC32(expr AS type ARRAY)` — see
    /// [`tidb_ast::CastStyle::JsonSumCrc32`]'s own doc for why this reuses
    /// [`CastExpr`] directly rather than a dedicated node. The `ARRAY`
    /// suffix is MANDATORY here (confirmed via `godump restore`:
    /// `JSON_SUM_CRC32(j AS SIGNED)`, with no `ARRAY`, is a genuine
    /// `ParseError` — real TiDB's own `parseJsonSumCrc32Func` rejects a
    /// non-array target type explicitly, `"JSON_SUM_CRC32 requires ARRAY
    /// type"`), unlike `CAST`/`CONVERT`'s own OPTIONAL suffix.
    pub(crate) fn parse_json_sum_crc32(&mut self) -> PResult<Expr> {
        self.advance(); // JSON_SUM_CRC32
        self.expect_op("(")?;
        let expr = self.parse_expr(prec::NONE)?;
        self.expect_kw(kw::AS)?;
        let cast_type = self.parse_cast_type()?;
        if !self.parse_array_suffix() {
            return Err(self.err_here("JSON_SUM_CRC32 requires ARRAY type"));
        }
        self.expect_op(")")?;
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(expr),
            cast_type,
            style: CastStyle::JsonSumCrc32,
            array: true,
        }))
    }

    /// Parses an optional trailing `ARRAY` suffix after a `CAST`/
    /// `CONVERT`/`JSON_SUM_CRC32` target type — see
    /// [`tidb_ast::CastExpr::array`]'s own doc.
    fn parse_array_suffix(&mut self) -> bool {
        if self.is_kw(kw::ARRAY) {
            self.advance();
            true
        } else {
            false
        }
    }

    /// Parses a `CAST`/`CONVERT` target type. See this module's own doc for
    /// how this differs from `crate::ddl`'s column-type grammar.
    fn parse_cast_type(&mut self) -> PResult<CastType> {
        if self.is_kw(kw::SIGNED) {
            self.advance();
            self.eat_int_suffix();
            Ok(CastType::Signed)
        } else if self.is_kw(kw::UNSIGNED) {
            self.advance();
            self.eat_int_suffix();
            Ok(CastType::Unsigned)
        } else if self.is_kw(kw::CHAR) || self.is_kw(kw::CHARACTER) {
            self.advance();
            let len = self.parse_optional_paren_uint()?;
            // Go's `Char OptFieldLen OptBinary` production accepts a bare
            // `BINARY` suffix as the binary charset. It is checked before
            // the longer CHARACTER SET / CHARSET forms and restores as a
            // BINARY cast type (`CHAR(3) BINARY` -> `BINARY(3)`).
            let charset = if self.is_kw(kw::BINARY) {
                self.advance();
                Some("BINARY".to_string())
            } else {
                let charset = self.parse_optional_charset_clause()?;
                // Go's Char rule resolves the charset's default collation at
                // parse time (`charset.GetDefaultCollation`, parser.y:9971):
                // an unknown name refuses the statement.
                if let Some(name) = &charset {
                    if known_charset_name(name).is_none() {
                        return Err(self.err_coded(
                            &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                            &format!("Unknown character set: '{name}'"),
                        ));
                    }
                }
                charset.map(|name| name.to_ascii_uppercase())
            };
            // `len` and `charset` are independent — both may be given
            // together (see `tidb_ast::CastType::Char`'s own doc for why
            // an EARLIER "charset dropped once a length is given"
            // hypothesis here was wrong; the real rule lives in restore,
            // keyed on the charset NAME, not on whether `len` is present).
            Ok(CastType::Char { len, charset })
        } else if self.is_kw(kw::BINARY) {
            self.advance();
            let len = self.parse_optional_paren_uint()?;
            Ok(CastType::Binary { len })
        } else if self.is_kw(kw::DECIMAL) {
            self.advance();
            if self.is_op("(") {
                self.advance();
                let flen = self.parse_uint_arg()?;
                let scale = if self.is_op(",") {
                    self.advance();
                    self.parse_uint_arg()?
                } else {
                    0
                };
                self.expect_op(")")?;
                Ok(CastType::Decimal { flen, scale })
            } else {
                // A bare `DECIMAL` with NO parens is a real (10, 0)
                // default, NOT "unspecified" — see `CastType::Decimal`'s
                // own doc.
                Ok(CastType::Decimal { flen: 10, scale: 0 })
            }
        } else if self.is_kw(kw::DATE) {
            self.advance();
            Ok(CastType::Date)
        } else if self.is_kw(kw::DATETIME) {
            self.advance();
            let fsp = self.parse_optional_paren_uint()?;
            Ok(CastType::DateTime { fsp })
        } else if self.is_kw(kw::TIME) {
            self.advance();
            let fsp = self.parse_optional_paren_uint()?;
            Ok(CastType::Time { fsp })
        } else if self.is_kw(kw::YEAR) {
            self.advance();
            Ok(CastType::Year)
        } else if self.is_kw(kw::DOUBLE) {
            self.advance();
            Ok(CastType::Double)
        } else if self.is_kw(kw::REAL) {
            // REAL follows the same SQL-mode switch as field types. It still
            // takes no parenthesized CAST argument in either mode.
            self.advance();
            Ok(if self.real_as_float {
                CastType::Float
            } else {
                CastType::Double
            })
        } else if self.is_kw(kw::FLOAT) {
            self.advance();
            self.parse_float_cast_type()
        } else if self.is_kw(kw::VECTOR) {
            self.advance();
            if self.is_op("<") {
                self.advance();
                if self.is_kw(kw::FLOAT) || self.is_kw(kw::FLOAT4) {
                    self.advance();
                } else {
                    return Err(self.err_here("only VECTOR<FLOAT> is supported"));
                }
                self.expect_op(">")?;
            }
            let dimensions = self.parse_optional_paren_uint()?;
            Ok(CastType::Vector { dimensions })
        } else if self.is_kw(kw::JSON) {
            self.advance();
            Ok(CastType::Json)
        } else {
            Err(self.err_here("expected a CAST/CONVERT target type"))
        }
    }

    /// `FLOAT`'s own precision argument, one (`FLOAT(p)`, a true IEEE
    /// bit-precision selector) or two (`FLOAT(M, D)`, the old-style
    /// precision/scale form — `D` is parsed but has no bearing on the
    /// resolved type). Either shape resolves the SAME way, confirmed via
    /// `godump restore`: `p <= 24` stays `FLOAT`, `25 <= p <= 53` resolves
    /// to `DOUBLE` AT PARSE TIME (this crate's `Value::Float` already
    /// covers both uniformly, so the distinction only matters for
    /// restore), `p > 53` is a genuine `ParseError`.
    fn parse_float_cast_type(&mut self) -> PResult<CastType> {
        if !self.is_op("(") {
            return Ok(CastType::Float);
        }
        self.advance();
        let m = self.parse_uint_arg()?;
        if self.is_op(",") {
            self.advance();
            self.parse_uint_arg()?;
        }
        self.expect_op(")")?;
        if m > 53 {
            // Go `expr_cast_parser.go:362`: `ErrTooBigPrecision` of package
            // `parser` is `terror.ClassParser.NewStd(mysql.ErrTooBigPrecision)`
            // -- `[parser:1426]`, the name argument `CAST`.
            return Err(self.err_coded(
                &crate::parser_errors::ERR_TOO_BIG_PRECISION,
                &format!("Too-big precision {m} specified for 'CAST'. Maximum is 53."),
            ));
        }
        Ok(if m > 24 {
            CastType::Double
        } else {
            CastType::Float
        })
    }

    /// Consumes an optional `(n)`, `n` a plain non-negative integer.
    fn parse_optional_paren_uint(&mut self) -> PResult<Option<u32>> {
        if self.is_op("(") {
            self.advance();
            let n = self.parse_uint_arg()?;
            self.expect_op(")")?;
            Ok(Some(n))
        } else {
            Ok(None)
        }
    }

    /// Consumes an optional `CHARACTER SET name` / `CHARSET name` clause.
    fn parse_optional_charset_clause(&mut self) -> PResult<Option<String>> {
        if self.is_kw(kw::CHARACTER) {
            self.advance();
            self.expect_kw(kw::SET)?;
        } else if self.is_kw(kw::CHARSET) {
            self.advance();
        } else {
            return Ok(None);
        }
        Ok(Some(self.parse_charset_name()?))
    }

    /// Parses one non-negative integer inside a type's `(...)` argument
    /// list.
    fn parse_uint_arg(&mut self) -> PResult<u32> {
        if self.peek().kind == TokenKind::IntLit {
            self.bump()
                .text
                .parse()
                .map_err(|_| self.err_here("invalid integer type argument"))
        } else {
            Err(self.err_here("expected integer type argument"))
        }
    }

    /// Consumes an optional `INT`/`INTEGER` suffix on `SIGNED`/`UNSIGNED` —
    /// BOTH spellings are real, valid synonyms here (confirmed via `godump
    /// restore`: `CAST(a AS SIGNED INT)` restores identically to `CAST(a
    /// AS SIGNED INTEGER)`/bare `SIGNED`), unlike the original code, which
    /// only recognized `INTEGER`.
    fn eat_int_suffix(&mut self) {
        if self.is_kw(kw::INT) || self.is_kw(kw::INTEGER) {
            self.advance();
        }
    }
}

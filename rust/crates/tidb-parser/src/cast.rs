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

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// `CAST(expr AS type)`.
    pub(crate) fn parse_cast(&mut self) -> PResult<Expr> {
        self.advance(); // CAST
        self.expect_op("(")?;
        let expr = self.parse_expression(prec::NONE)?;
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
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let expr = self.parse_expression(prec::NONE)?;
        if self.is_kw(kw::USING) {
            self.advance();
            let charset = self.parse_charset_name()?;
            self.expect_op(")")?;
            return Ok(Expr::ConvertUsing {
                name,
                expr: Box::new(expr),
                charset,
            });
        }
        self.expect_op(",")?;
        let cast_type = self.parse_cast_type()?;
        self.expect_op(")")?;
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(expr),
            cast_type,
            style: CastStyle::Convert,
            array: false,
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
        let expr = self.parse_expression(prec::UNARY)?;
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
    /// type"`), unlike `CAST`'s own OPTIONAL suffix.
    pub(crate) fn parse_json_sum_crc32(&mut self) -> PResult<Expr> {
        self.advance(); // JSON_SUM_CRC32
        self.expect_op("(")?;
        let expr = self.parse_expression(prec::NONE)?;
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
    /// `JSON_SUM_CRC32` target type — see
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
            let len = self.parse_optional_length()?;
            // Go `OptBinary`: with `BINARY` the type is binary, whatever
            // charset is named beside it.
            let (binary, charset) = self.parse_opt_binary()?;
            let charset = if binary {
                Some("BINARY".to_owned())
            } else {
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
            let len = self.parse_optional_length()?;
            Ok(CastType::Binary { len })
        } else if self.is_kw(kw::DECIMAL) || self.is_kw(kw::DEC) {
            self.advance();
            if self.is_op("(") {
                self.advance();
                let flen = self.parse_type_length()?;
                let scale = if self.is_op(",") {
                    self.advance();
                    self.parse_type_length()?
                } else {
                    None
                };
                self.expect_op(")")?;
                Ok(CastType::Decimal {
                    flen: flen.unwrap_or(10),
                    scale: scale.unwrap_or(0),
                })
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
            let fsp = self.parse_optional_length()?;
            Ok(CastType::DateTime { fsp })
        } else if self.is_kw(kw::TIME) {
            self.advance();
            let fsp = self.parse_optional_length()?;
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
            let double = self.parse_vector_element_type()?;
            let dimensions = self.parse_optional_length()?;
            if double {
                return Err(self.err_action("Only VECTOR is supported for now"));
            }
            Ok(CastType::Vector { dimensions })
        } else if self.is_kw(kw::JSON) {
            self.advance();
            Ok(CastType::Json)
        } else if let Some(name) = crate::ddl::geometry_type_name(self.peek().keyword)
            .filter(|&name| name != "GEOMETRY")
        {
            self.advance();
            Ok(CastType::Geometry(name))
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
        let m = self.parse_type_length()?.unwrap_or(0);
        if self.is_op(",") {
            self.advance();
            self.parse_type_length()?;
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

    /// Go `OptFieldLen`.
    fn parse_optional_length(&mut self) -> PResult<Option<i64>> {
        if !self.is_op("(") {
            return Ok(None);
        }
        self.advance();
        let length = self.parse_type_length()?;
        self.expect_op(")")?;
        Ok(length)
    }

    /// Go `OptBinary`: `[BINARY [CharsetKw CharsetName]]` or `CharsetKw
    /// CharsetName [BINARY]`.
    pub(crate) fn parse_opt_binary(&mut self) -> PResult<(bool, Option<String>)> {
        let mut binary = self.is_kw(kw::BINARY);
        if binary {
            self.advance();
        }
        if !self.starts_charset_kw() {
            return Ok((binary, None));
        }
        self.parse_charset_kw()?;
        let charset = self.parse_charset_name()?;
        if !binary && self.is_kw(kw::BINARY) {
            self.advance();
            binary = true;
        }
        Ok((binary, Some(charset)))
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

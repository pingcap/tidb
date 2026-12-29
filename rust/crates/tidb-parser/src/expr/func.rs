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

//! Built-in function calls whose argument shape the grammar spells out
//! rather than treating as a plain expression list: `INTERVAL`, the
//! date/time extractors, `CASE`, `ROW`, `DEFAULT`, `CHAR`, `WEIGHT_STRING`,
//! `POSITION`, `SUBSTRING`, `TRIM`, typed literals, ODBC escapes,
//! `MATCH ... AGAINST`, and the generic named-function fallback.
//!
//! This mirrors Go's `FunctionCallKeyword` / `FunctionCallNonKeyword` /
//! `FunctionCallGeneric` production families in `pkg/parser/parser.y`.

use super::*;
use tidb_lexer::kw;

impl<'sql> Parser<'sql> {
    /// `"INTERVAL" Expression TimeUnit`, or the function
    /// `INTERVAL(n, n1, ...)`. The two share `INTERVAL ( Expression`, and as in
    /// goyacc the comma decides. Where the grammar wants a `SimpleExpr`
    /// (`simple`), only the function fits.
    pub(super) fn parse_interval(&mut self, simple: bool) -> PResult<Interval> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        let value = if self.is_op("(") && (simple || !self.starts_subquery()) {
            self.advance();
            let first = self.parse_expression(prec::NONE)?;
            if self.is_op(",") {
                self.advance();
                let mut args = vec![first];
                args.append(&mut self.parse_expr_list()?);
                self.expect_op(")")?;
                return Ok(Interval::Call(Expr::Func {
                    name,
                    args,
                    origin_position,
                }));
            }
            if simple {
                return Err(self.err_here("INTERVAL is not a simple expression"));
            }
            self.expect_op(")")?;
            self.parse_infix_expr(Expr::Paren(Box::new(first)), u8::MAX, prec::NONE)?
        } else if simple {
            return Err(self.err_here("INTERVAL is not a simple expression"));
        } else {
            self.parse_expression(prec::NONE)?
        };
        Ok(Interval::Value(Expr::Interval {
            value: Box::new(value),
            unit: self.parse_time_unit()?,
        }))
    }

    /// `"INTERVAL" Expression TimeUnit` where nothing else may stand.
    pub(super) fn parse_interval_value(&mut self) -> PResult<Expr> {
        self.expect_kw(kw::INTERVAL)?;
        Ok(Expr::Interval {
            value: Box::new(self.parse_expression(prec::NONE)?),
            unit: self.parse_time_unit()?,
        })
    }

    /// `EXTRACT '(' TimeUnit "FROM" Expression ')'`.
    pub(super) fn parse_extract(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let unit = self.parse_time_unit()?;
        self.expect_kw(kw::FROM)?;
        let value = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::Extract {
            name,
            unit,
            value: Box::new(value),
        })
    }

    /// Go `TimeUnit`: a [`Self::parse_timestamp_unit`] or a composite unit.
    pub(crate) fn parse_time_unit(&mut self) -> PResult<String> {
        let token = self.peek();
        match token.keyword {
            kw::SECOND_MICROSECOND
            | kw::MINUTE_MICROSECOND
            | kw::MINUTE_SECOND
            | kw::HOUR_MICROSECOND
            | kw::HOUR_SECOND
            | kw::HOUR_MINUTE
            | kw::DAY_MICROSECOND
            | kw::DAY_SECOND
            | kw::DAY_MINUTE
            | kw::DAY_HOUR
            | kw::YEAR_MONTH => Ok(self.bump().text.to_ascii_uppercase()),
            _ => self.parse_timestamp_unit(),
        }
    }

    /// Go `TimestampUnit`: a single unit, also under its `SQL_TSI_` name.
    pub(crate) fn parse_timestamp_unit(&mut self) -> PResult<String> {
        let unit = match self.peek().keyword {
            kw::MICROSECOND => "MICROSECOND",
            kw::SECOND | kw::SQL_TSI_SECOND => "SECOND",
            kw::MINUTE | kw::SQL_TSI_MINUTE => "MINUTE",
            kw::HOUR | kw::SQL_TSI_HOUR => "HOUR",
            kw::DAY | kw::SQL_TSI_DAY => "DAY",
            kw::WEEK | kw::SQL_TSI_WEEK => "WEEK",
            kw::MONTH | kw::SQL_TSI_MONTH => "MONTH",
            kw::QUARTER | kw::SQL_TSI_QUARTER => "QUARTER",
            kw::YEAR | kw::SQL_TSI_YEAR => "YEAR",
            _ => return Err(self.err_here("expected a time unit")),
        };
        self.advance();
        Ok(unit.to_owned())
    }

    /// `TIMESTAMPADD(unit, interval, datetime_expr)` — see
    /// `tidb_ast::Expr::TimestampAdd`'s own doc for why `unit` is a
    /// dedicated field, not an ordinary parsed argument expression.
    pub(crate) fn parse_timestamp_add(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let unit = self.parse_timestamp_unit()?;
        self.expect_op(",")?;
        let interval = self.parse_expression(prec::NONE)?;
        self.expect_op(",")?;
        let expr = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::TimestampAdd {
            name,
            unit,
            interval: Box::new(interval),
            expr: Box::new(expr),
        })
    }

    /// `TIMESTAMPDIFF(unit, expr1, expr2)` — see
    /// `tidb_ast::Expr::TimestampDiff`'s own doc.
    pub(crate) fn parse_timestamp_diff(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let unit = self.parse_timestamp_unit()?;
        self.expect_op(",")?;
        let expr1 = self.parse_expression(prec::NONE)?;
        self.expect_op(",")?;
        let expr2 = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::TimestampDiff {
            name,
            unit,
            expr1: Box::new(expr1),
            expr2: Box::new(expr2),
        })
    }

    /// `DATE_ADD`/`DATE_SUB '(' Expression ',' "INTERVAL" Expression TimeUnit ')'`.
    pub(super) fn parse_date_arith(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let date = self.parse_expression(prec::NONE)?;
        self.expect_op(",")?;
        let interval = self.parse_interval_value()?;
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args: vec![date, interval],
            origin_position,
        })
    }

    /// `ADDDATE`/`SUBDATE`, whose second argument is an `INTERVAL` or a number
    /// of days, which Go reads as `INTERVAL n DAY`.
    pub(super) fn parse_adddate_or_subdate(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let date = self.parse_expression(prec::NONE)?;
        self.expect_op(",")?;
        let interval = if self.is_kw(kw::INTERVAL) {
            match self.parse_interval(false)? {
                Interval::Value(interval) if self.is_op(")") => interval,
                Interval::Value(interval) => {
                    let sum = self.parse_interval_plus(interval)?;
                    days(self.parse_infix_expr(sum, prec::ADD_SUB, prec::NONE)?)
                }
                Interval::Call(call) => days(self.parse_infix_expr(call, u8::MAX, prec::NONE)?),
            }
        } else {
            days(self.parse_expression(prec::NONE)?)
        };
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args: vec![date, interval],
            origin_position: 0,
        })
    }

    /// `GET_FORMAT(DATE|TIME|DATETIME|TIMESTAMP, format_expr)` — see
    /// `tidb_ast::Expr::GetFormat`'s own doc for why `TIMESTAMP` collapses
    /// into the SAME selector as `DATETIME`.
    pub(crate) fn parse_get_format(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let selector = if self.is_kw(kw::DATE) {
            self.advance();
            GetFormatSelector::Date
        } else if self.is_kw(kw::TIME) {
            self.advance();
            GetFormatSelector::Time
        } else if self.is_kw(kw::DATETIME) || self.is_kw(kw::TIMESTAMP) {
            self.advance();
            GetFormatSelector::Datetime
        } else {
            return Err(self.err_here("expected DATE, TIME, DATETIME, or TIMESTAMP"));
        };
        self.expect_op(",")?;
        let expr = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::GetFormat {
            name,
            selector,
            expr: Box::new(expr),
        })
    }

    /// `CASE [value] (WHEN cond THEN result)+ [ELSE result] END`. At least
    /// one `WHEN` clause is required — real MySQL rejects `CASE END`/
    /// `CASE 1 END` at parse time (confirmed via `godump restore`, not
    /// assumed), so this errors the same way rather than accepting an
    /// empty `when_clauses` the evaluator would need to special-case.
    pub(crate) fn parse_case(&mut self) -> PResult<Expr> {
        self.advance(); // CASE
        let value = if self.is_kw(kw::WHEN) {
            None
        } else {
            Some(Box::new(self.parse_expression(prec::NONE)?))
        };
        let mut when_clauses = Vec::new();
        while self.is_kw(kw::WHEN) {
            self.advance();
            let cond = self.parse_expression(prec::NONE)?;
            self.expect_kw(kw::THEN)?;
            let result = self.parse_expression(prec::NONE)?;
            when_clauses.push((cond, result));
        }
        if when_clauses.is_empty() {
            return Err(self.err_here("CASE requires at least one WHEN clause"));
        }
        let else_clause = if self.is_kw(kw::ELSE) {
            self.advance();
            Some(Box::new(self.parse_expression(prec::NONE)?))
        } else {
            None
        };
        self.expect_kw(kw::END)?;
        Ok(Expr::Case {
            value,
            when_clauses,
            else_clause,
        })
    }

    /// `ROW(expr, expr, ...)` — an explicit row/tuple constructor, requiring
    /// 2+ elements (confirmed via `godump restore`: `ROW(1)`/`ROW()` are
    /// both genuine `ParseError`s, read from
    /// `pkg/parser/expr_prefix_parser.go`'s `parsePrefixKeywordExpr`,
    /// `case row:`). See [`tidb_ast::Expr::Row`]'s own doc for why a bare
    /// `(expr, expr, ...)` (no `ROW` keyword) builds the identical node —
    /// that shape is handled by the primary `"("` case in `parse_prefix_expr`,
    /// not here.
    pub(crate) fn parse_row_constructor(&mut self) -> PResult<Expr> {
        self.advance(); // ROW
        self.expect_op("(")?;
        let mut values = vec![self.parse_expression(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            values.push(self.parse_expression(prec::NONE)?);
        }
        if values.len() < 2 {
            return Err(self.err_here("ROW constructor requires at least 2 elements"));
        }
        self.expect_op(")")?;
        Ok(Expr::Row(values))
    }

    /// `DEFAULT '(' SimpleIdent ')'`: the column's own default value.
    pub(crate) fn parse_default_expr(&mut self) -> PResult<Expr> {
        self.advance(); // DEFAULT
        self.expect_op("(")?;
        let column = self.parse_simple_ident()?;
        self.expect_op(")")?;
        Ok(Expr::Default(Some(column)))
    }

    /// `CHAR(expr, ...)` / `CHAR(expr, ... USING charset)` — desugars to a
    /// plain [`Expr::Func`] call (`name: "char_func"`) rather than a
    /// dedicated AST node: real TiDB's own hand-written parser
    /// (`pkg/parser/expr_func_parser.go`'s `parseCharFuncCall`) ALWAYS
    /// renames the function to `char_func` and appends one extra
    /// argument — the charset name as a string literal if `USING` was
    /// given, else a `NULL` literal — confirmed via `godump restore`:
    /// `CHAR(97, 100)` restores as `char_func(97, 100, NULL)`, `CHAR(1
    /// USING gbk)` as `char_func(1, 'gbk')`. `CHAR()` is a syntax error:
    /// `"CHAR" '(' ExpressionList ')'` needs an argument. `CHAR_FUNC(...)` typed directly by a user (the
    /// desugared name itself) is NOT a lexer keyword and needs no
    /// dispatch arm at all — it already reaches the generic
    /// [`Parser::parse_named_func`] path via [`Parser::parse_ident_or_func`],
    /// which appends no sentinel (confirmed via `godump restore`).
    /// `USING` accepts the same identifier/keyword or quoted-string token
    /// shape as Go's `parseCharFuncCall`, then validates/canonicalizes it
    /// through the shared charset registry (`GetCharsetInfo` in Go).
    pub(crate) fn parse_char_func(&mut self) -> PResult<Expr> {
        self.advance(); // CHAR
        self.expect_op("(")?;
        let mut args = vec![self.parse_expression(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            args.push(self.parse_expression(prec::NONE)?);
        }
        if self.is_kw(kw::USING) {
            self.advance();
            let charset = self.parse_charset_name()?;
            args.push(Expr::RawString(charset));
        } else {
            args.push(Expr::Null);
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name: "char_func".into(),
            args,
            origin_position: 0,
        })
    }

    /// `WEIGHT_STRING(expr [AS {CHAR|CHARACTER|BINARY}(len)])` — read
    /// directly from real TiDB's own hand-written parser
    /// (`pkg/parser/expr_func_parser.go`'s `parseWeightStringFuncCall`).
    /// `CHARACTER` is a real synonym for `CHAR` here, collapsing to the
    /// SAME `WeightStringType::Char` — see `tidb_ast::Expr::WeightString`'s
    /// own doc for the exact restore shape this produces. `len` is a
    /// plain integer literal with no range check beyond fitting `u64`
    /// (real TiDB's own grammar only accepts `LengthNum = intLit`, no
    /// general expression here).
    pub(crate) fn parse_weight_string(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let expr = self.parse_expression(prec::NONE)?;
        let as_type = if self.is_kw(kw::AS) {
            self.advance();
            let ty = if self.is_kw(kw::CHAR) || self.is_kw(kw::CHARACTER) {
                self.advance();
                WeightStringType::Char
            } else if self.is_kw(kw::BINARY) {
                self.advance();
                WeightStringType::Binary
            } else {
                return Err(self.err_here("expected CHAR or BINARY"));
            };
            self.expect_op("(")?;
            if self.peek().kind != TokenKind::IntLit {
                return Err(self.err_here("expected integer type argument"));
            }
            let len: u64 = self
                .bump()
                .text
                .parse()
                .map_err(|_| self.err_here("invalid integer type argument"))?;
            self.expect_op(")")?;
            Some((ty, len))
        } else {
            None
        };
        self.expect_op(")")?;
        Ok(Expr::WeightString {
            name,
            expr: Box::new(expr),
            as_type,
        })
    }

    /// `POSITION(substr IN str)` — read directly from real TiDB's own
    /// hand-written parser (`pkg/parser/expr_cast_parser.go`'s
    /// `parsePositionFunc`). `substr` parses at `prec::PREDICATE + 1` so
    /// the mandatory `IN` keyword is never swallowed as the SQL `IN`
    /// predicate operator while parsing `substr` itself — see
    /// `tidb_ast::Expr::Position`'s own doc.
    pub(crate) fn parse_position_func(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let substr = self.parse_expression(prec::PREDICATE + 1)?;
        self.expect_kw(kw::IN)?;
        let str = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::Position {
            name,
            substr: Box::new(substr),
            str: Box::new(str),
        })
    }

    /// `SUBSTRING`, `SUBSTR` or `MID`: `(str, pos[, len])` or
    /// `(str FROM pos [FOR len])`, which are one call in Go.
    pub(super) fn parse_substring_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let mut args = vec![self.parse_expression(prec::NONE)?];
        let from = self.is_kw(kw::FROM);
        if from {
            self.advance();
        } else {
            self.expect_op(",")?;
        }
        args.push(self.parse_expression(prec::NONE)?);
        if if from { self.is_kw(kw::FOR) } else { self.is_op(",") } {
            self.advance();
            args.push(self.parse_expression(prec::NONE)?);
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args,
            origin_position,
        })
    }

    /// `TRIM(expr)` / `TRIM([remstr] FROM expr)` / `TRIM(direction
    /// [remstr] FROM expr)` — read directly from real TiDB's own
    /// hand-written parser (`pkg/parser/expr_cast_parser.go`'s
    /// `parseTrimFunc`), see `tidb_ast::Expr::Trim`'s own doc for the
    /// exact restore rules this must produce. `direction FROM expr`
    /// (no `remstr` written) defaults `remstr` to a single-space STRING
    /// literal — confirmed via `godump restore` to restore WITH the
    /// usual `_UTF8MB4` charset introducer (`TRIM(BOTH FROM x)` restores
    /// as `` TRIM(BOTH _UTF8MB4' ' FROM x) ``), so a plain
    /// [`Expr::String`], not [`Expr::RawString`].
    pub(crate) fn parse_trim(&mut self) -> PResult<Expr> {
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let direction = if self.is_kw(kw::BOTH) {
            self.advance();
            Some(TrimDirection::Both)
        } else if self.is_kw(kw::LEADING) {
            self.advance();
            Some(TrimDirection::Leading)
        } else if self.is_kw(kw::TRAILING) {
            self.advance();
            Some(TrimDirection::Trailing)
        } else {
            None
        };
        if let Some(direction) = direction {
            let remstr = if self.is_kw(kw::FROM) {
                Expr::String(" ".to_string())
            } else {
                self.parse_expression(prec::NONE)?
            };
            self.expect_kw(kw::FROM)?;
            let expr = self.parse_expression(prec::NONE)?;
            self.expect_op(")")?;
            return Ok(Expr::Trim {
                name,
                expr: Box::new(expr),
                remstr: Some(Box::new(remstr)),
                direction: Some(direction),
            });
        }
        let first = self.parse_expression(prec::NONE)?;
        if self.is_kw(kw::FROM) {
            self.advance();
            let expr = self.parse_expression(prec::NONE)?;
            self.expect_op(")")?;
            return Ok(Expr::Trim {
                name,
                expr: Box::new(expr),
                remstr: Some(Box::new(first)),
                direction: None,
            });
        }
        self.expect_op(")")?;
        Ok(Expr::Trim {
            name,
            expr: Box::new(first),
            remstr: None,
            direction: None,
        })
    }

    /// `DATE`/`TIME`/`TIMESTAMP 'literal'` — an ODBC-style typed literal,
    /// only ever called once the caller has already confirmed the
    /// keyword is immediately followed by a string-literal token. See
    /// `tidb_ast::CastStyle::DateLiteral`'s own doc for the exact shape
    /// this builds and reuses `tidb_ast::Expr::Cast` for.
    pub(crate) fn parse_typed_literal(
        &mut self,
        style: CastStyle,
        cast_type: CastType,
    ) -> PResult<Expr> {
        self.advance(); // DATE / TIME / TIMESTAMP
        let lit = self.bump();
        let text = self.decode_string(&lit.text);
        // go `parsePrefixTimeLiteral`: a TIME/TIMESTAMP literal's fsp comes
        // from the TEXT's own fractional digits (`TIME'10:59:59.9'` carries
        // fsp 1 and answers `105959.9` under `+ 0`), not the type's fsp-0
        // default, which would round `.9` up to the next hour.
        let cast_type = match (&style, &cast_type, text.rfind('.')) {
            (CastStyle::TimeLiteral, CastType::Time { fsp: None }, Some(dot))
            | (CastStyle::TimestampLiteral, CastType::DateTime { fsp: None }, Some(dot))
                if text[dot + 1..].bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                let fsp = (text.len() - dot - 1).min(6) as i64;
                match cast_type {
                    CastType::Time { .. } => CastType::Time { fsp: Some(fsp) },
                    CastType::DateTime { .. } => CastType::DateTime { fsp: Some(fsp) },
                    other => other,
                }
            }
            _ => cast_type,
        };
        Ok(Expr::Cast(CastExpr {
            expr: Box::new(Expr::String(text)),
            cast_type,
            style,
            array: false,
        }))
    }

    /// `{d 'literal'}` / `{t 'literal'}` / `{ts 'literal'}` — an ODBC
    /// escape-sequence literal, read directly from
    /// `pkg/parser/expr_parser.go`'s `parsePrefixExpr` (`case '{':` arm):
    /// the type identifier's TEXT (not its token kind) decides the shape
    /// — only the exact strings `"d"`/`"t"`/`"ts"`, in lower case,
    /// produce a typed literal, reusing the SAME
    /// `tidb_ast::CastStyle::DateLiteral`/`TimeLiteral`/`TimestampLiteral`
    /// shape `DATE`/`TIME`/`TIMESTAMP 'literal'` already builds
    /// (confirmed via `godump restore`: both forms restore
    /// byte-identically). The inner value is the full expression owned by
    /// Go's `Expression` production, not only a string literal. Any OTHER type identifier
    /// (`fn`, `date`, `time`, `timestamp`, ...) is a pass-through: the
    /// braces are discarded and the inner expression alone survives —
    /// real TiDB's own `default:` arm.
    pub(crate) fn parse_odbc_escape(&mut self) -> PResult<Expr> {
        self.advance(); // '{'
        let typ = self.parse_identifier()?;
        let typed = match typ.as_str() {
            "d" => Some((CastStyle::DateLiteral, CastType::Date)),
            "t" => Some((CastStyle::TimeLiteral, CastType::Time { fsp: None })),
            "ts" => Some((
                CastStyle::TimestampLiteral,
                CastType::DateTime { fsp: None },
            )),
            _ => None,
        };
        if let Some((style, cast_type)) = typed {
            let value = self.parse_expression(prec::NONE)?;
            self.expect_op("}")?;
            return Ok(Expr::Cast(CastExpr {
                expr: Box::new(value),
                cast_type,
                style,
                array: false,
            }));
        }
        let inner = self.parse_expression(prec::NONE)?;
        self.expect_op("}")?;
        Ok(inner)
    }

    /// `MATCH(col, ...) AGAINST(expr [search_modifier])` — read directly from
    /// real TiDB's own hand-written parser (`pkg/parser/expr_parser.go`'s
    /// `parseMatchAgainstExpr`), see `tidb_ast::Expr::MatchAgainst`'s own
    /// doc. The `AGAINST` argument parses at `prec::PREDICATE + 1` (the
    /// SAME bound `BETWEEN`'s low operand and `LIKE`/`REGEXP`'s pattern
    /// already use), so a following `IN`/`WITH` modifier keyword is left
    /// for this function's own modifier parsing rather than being
    /// swallowed as part of the `AGAINST` expression itself.
    pub(crate) fn parse_match_against(&mut self) -> PResult<Expr> {
        self.advance(); // MATCH
        self.expect_op("(")?;
        let mut columns: Vec<tidb_ast::NamePath> = vec![self.parse_column_name()?.into()];
        while self.is_op(",") {
            self.advance();
            columns.push(self.parse_column_name()?.into());
        }
        self.expect_op(")")?;
        self.expect_kw(kw::AGAINST)?;
        self.expect_op("(")?;
        let against = self.parse_expression(prec::PREDICATE + 1)?;
        let modifier = if self.is_kw(kw::IN) {
            self.advance();
            if self.is_kw(kw::BOOLEAN) {
                self.advance();
                self.expect_kw(kw::MODE)?;
                // Real TiDB rejects this specific combination at parse
                // time (confirmed by reading `parseMatchAgainstExpr`),
                // rather than silently accepting a modifier restore can't
                // represent (`MatchAgainst.Restore` would need to print
                // both suffixes, which its own real grammar never allows).
                if self.is_kw(kw::WITH) {
                    return Err(
                        self.err_here("IN BOOLEAN MODE WITH QUERY EXPANSION is not supported")
                    );
                }
                MatchModifier::BooleanMode
            } else if self.is_kw(kw::NATURAL) {
                self.advance();
                self.expect_kw(kw::LANGUAGE)?;
                self.expect_kw(kw::MODE)?;
                if self.is_kw(kw::WITH) {
                    self.advance();
                    self.expect_kw(kw::QUERY)?;
                    self.expect_kw(kw::EXPANSION)?;
                    MatchModifier::QueryExpansion
                } else {
                    MatchModifier::None
                }
            } else {
                return Err(self.err_here("expected BOOLEAN or NATURAL LANGUAGE after IN"));
            }
        } else if self.is_kw(kw::WITH) {
            self.advance();
            self.expect_kw(kw::QUERY)?;
            self.expect_kw(kw::EXPANSION)?;
            MatchModifier::QueryExpansion
        } else {
            MatchModifier::None
        };
        self.expect_op(")")?;
        Ok(Expr::MatchAgainst {
            columns,
            against: Box::new(against),
            modifier,
        })
    }

    /// `SimpleIdent` or `FunctionCallGeneric`: `Identifier '.' Identifier '('`,
    /// or `identifier '('`, whose name is no keyword.
    pub(super) fn parse_ident_or_func(&mut self) -> PResult<Expr> {
        if self.peek().kind == TokenKind::Ident && self.is_op_at(1, "(") {
            // `VALUES(column)` is a keyword's node: a quoted name is a call.
            if self.peek().text.eq_ignore_ascii_case("values") {
                let origin_position = self.peek().offset;
                return Ok(Expr::GenericFuncCall {
                    schema: tidb_ast::Name::default(),
                    name: tidb_ast::Name::new(self.parse_identifier()?),
                    args: self.parse_call_args()?,
                    origin_position,
                });
            }
            return self.parse_named_func();
        }
        if self.is_op_at(1, ".") && self.is_op_at(3, "(") {
            let origin_position = self.peek().offset;
            let schema = self.parse_identifier()?;
            self.advance(); // .
            let name = self.parse_identifier()?;
            return Ok(Expr::GenericFuncCall {
                schema: tidb_ast::Name::new(schema),
                name: tidb_ast::Name::new(name),
                args: self.parse_call_args()?,
                origin_position,
            });
        }
        Ok(Expr::Column(self.parse_simple_ident()?))
    }

    /// Go `SimpleIdent`: `[[schema.]table.]column`.
    pub(super) fn parse_simple_ident(&mut self) -> PResult<tidb_ast::NamePath> {
        self.parse_dotted_name(3)
    }
}

/// An `INTERVAL` in an expression, as [`Parser::parse_interval`] reads it.
pub(super) enum Interval {
    /// The function `INTERVAL(n, n1, ...)`.
    Call(Expr),
    /// The [`Expr::Interval`] of a date arithmetic.
    Value(Expr),
}

/// `n` days, as an [`Expr::Interval`].
fn days(n: Expr) -> Expr {
    Expr::Interval {
        value: Box::new(n),
        unit: "DAY".to_owned(),
    }
}

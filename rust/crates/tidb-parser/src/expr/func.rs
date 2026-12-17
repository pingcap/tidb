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
    /// Distinguishes `INTERVAL (expr) UNIT` from the unrelated scalar
    /// `INTERVAL(expr, ...)` function.  Go's grammar resolves this ambiguity
    /// with dedicated productions; the hand-written parser must look through
    /// the balanced parentheses and inspect the following unit token.
    pub(crate) fn interval_paren_is_temporal(&self) -> bool {
        if self.peek_n(1).kind != TokenKind::Op || self.peek_n(1).text != "(" {
            return false;
        }
        let mut depth = 0usize;
        let mut has_top_level_comma = false;
        let mut index = self.pos + 1;
        while let Some(token) = self.toks.get(index) {
            if token.kind == TokenKind::Op {
                match token.text.as_ref() {
                    "(" => depth += 1,
                    ")" => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            let Some(unit) = self.toks.get(index + 1) else {
                                return false;
                            };
                            return !has_top_level_comma
                                && unit.kind == TokenKind::Keyword
                                && is_interval_unit(unit.text.as_ref());
                        }
                    }
                    "," if depth == 1 => has_top_level_comma = true,
                    _ => {}
                }
            }
            index += 1;
        }
        false
    }

    /// Parses `INTERVAL value unit`. The unit keyword naturally stops the
    /// value's own expression parse (it isn't a recognized infix operator),
    /// so no special precedence handling is needed to separate the two.
    pub(crate) fn parse_interval(&mut self) -> PResult<Expr> {
        self.advance(); // INTERVAL
        let value = self.parse_expr(prec::NONE)?;
        if self.peek().kind != TokenKind::Keyword {
            return Err(self.err_here("expected an INTERVAL unit"));
        }
        let unit = self.bump().text.to_ascii_uppercase();
        let unit = unit.strip_prefix("SQL_TSI_").unwrap_or(&unit).to_string();
        Ok(Expr::Interval {
            value: Box::new(value),
            unit,
        })
    }

    /// Parses `EXTRACT(unit FROM expr)` — the unit keyword comes FIRST
    /// (unlike `INTERVAL value unit`'s own order), so it's read directly
    /// off the token stream rather than via `parse_expr`.
    pub(crate) fn parse_extract(&mut self) -> PResult<Expr> {
        self.advance(); // EXTRACT
        self.expect_op("(")?;
        if self.peek().kind != TokenKind::Keyword {
            return Err(self.err_here("expected an EXTRACT unit"));
        }
        let unit = self.bump().text.to_ascii_uppercase();
        self.expect_kw(kw::FROM)?;
        let value = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::Extract {
            unit,
            value: Box::new(value),
        })
    }

    /// Parses Go's closed `TimeUnit` production.
    pub(crate) fn parse_bare_time_unit(&mut self) -> PResult<String> {
        if !matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword) {
            return Err(self.err_here("expected a time unit"));
        }
        let written = self.peek().text.to_ascii_uppercase();
        let unit = match written.as_str() {
            "SQL_TSI_SECOND" => "SECOND",
            "SQL_TSI_MINUTE" => "MINUTE",
            "SQL_TSI_HOUR" => "HOUR",
            "SQL_TSI_DAY" => "DAY",
            "SQL_TSI_WEEK" => "WEEK",
            "SQL_TSI_MONTH" => "MONTH",
            "SQL_TSI_QUARTER" => "QUARTER",
            "SQL_TSI_YEAR" => "YEAR",
            "MICROSECOND" | "SECOND" | "MINUTE" | "HOUR" | "DAY" | "WEEK" | "MONTH" | "QUARTER"
            | "YEAR" | "SECOND_MICROSECOND" | "MINUTE_MICROSECOND" | "MINUTE_SECOND"
            | "HOUR_MICROSECOND" | "HOUR_SECOND" | "HOUR_MINUTE" | "DAY_MICROSECOND"
            | "DAY_SECOND" | "DAY_MINUTE" | "DAY_HOUR" | "YEAR_MONTH" => written.as_str(),
            _ => return Err(self.err_here("expected a time unit")),
        }
        .to_owned();
        self.advance();
        Ok(unit)
    }

    /// `TIMESTAMPADD(unit, interval, datetime_expr)` — see
    /// `tidb_ast::Expr::TimestampAdd`'s own doc for why `unit` is a
    /// dedicated field, not an ordinary parsed argument expression.
    pub(crate) fn parse_timestamp_add(&mut self) -> PResult<Expr> {
        self.advance(); // TIMESTAMPADD
        self.expect_op("(")?;
        let unit = self.parse_bare_time_unit()?;
        self.expect_op(",")?;
        let interval = self.parse_expr(prec::NONE)?;
        self.expect_op(",")?;
        let expr = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::TimestampAdd {
            unit,
            interval: Box::new(interval),
            expr: Box::new(expr),
        })
    }

    /// `TIMESTAMPDIFF(unit, expr1, expr2)` — see
    /// `tidb_ast::Expr::TimestampDiff`'s own doc.
    pub(crate) fn parse_timestamp_diff(&mut self) -> PResult<Expr> {
        self.advance(); // TIMESTAMPDIFF
        self.expect_op("(")?;
        let unit = self.parse_bare_time_unit()?;
        if !matches!(
            unit.as_str(),
            "MICROSECOND"
                | "SECOND"
                | "MINUTE"
                | "HOUR"
                | "DAY"
                | "WEEK"
                | "MONTH"
                | "QUARTER"
                | "YEAR"
        ) {
            return Err(self.err_here("TIMESTAMPDIFF requires a single time unit"));
        }
        self.expect_op(",")?;
        let expr1 = self.parse_expr(prec::NONE)?;
        self.expect_op(",")?;
        let expr2 = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::TimestampDiff {
            unit,
            expr1: Box::new(expr1),
            expr2: Box::new(expr2),
        })
    }

    /// `ADDDATE`/`SUBDATE(date, interval_or_days)` — a genuinely dual-form
    /// MySQL grammar: the second argument is EITHER an explicit `INTERVAL
    /// n unit` (identical to `DATE_ADD`/`DATE_SUB`'s own only form) OR a
    /// bare number, silently meaning `INTERVAL n DAY` — confirmed via
    /// `godump restore`: `ADDDATE(d, -1)` restores as `ADDDATE(d, INTERVAL
    /// -1 DAY)`, and the function NAME as written is preserved (never
    /// rewritten to `DATE_ADD`, unlike this crate's own `date_expr ±
    /// INTERVAL amount unit` desugaring). `DATE_ADD`/`DATE_SUB` do NOT
    /// have this bare-number shorthand (a bare number there is a genuine
    /// `ParseError`, confirmed via `godump restore`). Both forms restore
    /// as an ordinary 2-arg `Expr::Func` call with the second argument
    /// NORMALIZED to always be `Expr::Interval` — `tidb_expr::func`'s own
    /// `DATE_ADD`/`DATE_SUB` evaluation dispatch already expects exactly
    /// this shape (evaluation itself stays scoped to those two names,
    /// unaffected here).
    pub(crate) fn parse_adddate_or_subdate(&mut self, name: &str) -> PResult<Expr> {
        self.advance(); // ADDDATE / SUBDATE
        self.expect_op("(")?;
        let date = self.parse_expr(prec::NONE)?;
        self.expect_op(",")?;
        let amount = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        let interval = match amount {
            Expr::Interval { .. } => amount,
            other => Expr::Interval {
                value: Box::new(other),
                unit: "DAY".to_string(),
            },
        };
        Ok(Expr::Func {
            name: tidb_ast::ToSmolStr::to_smolstr(&name),
            args: vec![date, interval],
            origin_position: 0,
        })
    }

    /// `GET_FORMAT(DATE|TIME|DATETIME|TIMESTAMP, format_expr)` — see
    /// `tidb_ast::Expr::GetFormat`'s own doc for why `TIMESTAMP` collapses
    /// into the SAME selector as `DATETIME`.
    pub(crate) fn parse_get_format(&mut self) -> PResult<Expr> {
        self.advance(); // GET_FORMAT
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
        let expr = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::GetFormat {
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
            Some(Box::new(self.parse_expr(prec::NONE)?))
        };
        let mut when_clauses = Vec::new();
        while self.is_kw(kw::WHEN) {
            self.advance();
            let cond = self.parse_expr(prec::NONE)?;
            self.expect_kw(kw::THEN)?;
            let result = self.parse_expr(prec::NONE)?;
            when_clauses.push((cond, result));
        }
        if when_clauses.is_empty() {
            return Err(self.err_here("CASE requires at least one WHEN clause"));
        }
        let else_clause = if self.is_kw(kw::ELSE) {
            self.advance();
            Some(Box::new(self.parse_expr(prec::NONE)?))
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
    /// that shape is handled by the primary `"("` case in `parse_prefix`,
    /// not here.
    pub(crate) fn parse_row_constructor(&mut self) -> PResult<Expr> {
        self.advance(); // ROW
        self.expect_op("(")?;
        let mut values = vec![self.parse_expr(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            values.push(self.parse_expr(prec::NONE)?);
        }
        self.expect_op(")")?;
        if values.len() < 2 {
            return Err(self.err_here("ROW constructor requires at least 2 elements"));
        }
        Ok(Expr::Row(values))
    }

    /// `DEFAULT(col)` — the column's own `DEFAULT` value. `col` is a
    /// DOTTED COLUMN-NAME PATH specifically,
    /// NOT an arbitrary expression (confirmed via `godump restore`:
    /// `DEFAULT(1+1)`/`DEFAULT()`/`DEFAULT(a,b)` are all genuine
    /// `ParseError`s) — reuses [`Parser::parse_name_path`] rather than
    /// [`Parser::parse_expr`]. A bare `DEFAULT` (no parens) is ALSO a
    /// genuine `ParseError` in this general-expression context (real
    /// TiDB's own grammar only allows it in `VALUES`/`SET`-assignment
    /// positions, a separate, unmodelled scope), so this function is
    /// dispatched to UNCONDITIONALLY for the `DEFAULT` keyword, not
    /// gated on a lookahead.
    pub(crate) fn parse_default_expr(&mut self) -> PResult<Expr> {
        self.advance(); // DEFAULT
        self.expect_op("(")?;
        let path = self.parse_name_path()?;
        self.expect_op(")")?;
        // Go's hand-written parser returns `DEFAULT(col)` as an ordinary
        // prefix leaf (`parseDefaultExpr`), so operators may follow it.
        Ok(Expr::Default(Some(path.into())))
    }

    /// `CHAR(expr, ...)` / `CHAR(expr, ... USING charset)` — desugars to a
    /// plain [`Expr::Func`] call (`name: "CHAR_FUNC"`) rather than a
    /// dedicated AST node: real TiDB's own hand-written parser
    /// (`pkg/parser/expr_func_parser.go`'s `parseCharFuncCall`) ALWAYS
    /// renames the function to `char_func` and appends one extra
    /// argument — the charset name as a string literal if `USING` was
    /// given, else a `NULL` literal — confirmed via `godump restore`:
    /// `CHAR(97, 100)` restores as `CHAR_FUNC(97, 100, NULL)`, `CHAR(1
    /// USING gbk)` as `CHAR_FUNC(1, 'gbk')`. `CHAR()` with ZERO
    /// arguments is a real, EARLIER short-circuit in real TiDB's own
    /// `parseScalarFuncCall` (an empty-parens check that runs BEFORE
    /// dispatching to any function-specific parser) — it restores as
    /// bare `CHAR()`, the name UNCHANGED and no `NULL` sentinel
    /// appended, so that case is handled separately here, before any
    /// argument parsing. `CHAR_FUNC(...)` typed directly by a user (the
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
        if self.is_op(")") {
            self.advance();
            return Ok(Expr::Func {
                name: "CHAR".into(),
                args: vec![],
                origin_position: 0,
            });
        }
        let mut args = vec![self.parse_expr(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            args.push(self.parse_expr(prec::NONE)?);
        }
        if self.is_kw(kw::USING) {
            self.advance();
            let raw = self.parse_using_charset_name()?;
            let charset = known_charset_name(&raw).ok_or_else(|| {
                self.err_coded(
                    &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                    &format!("Unknown character set: '{raw}'"),
                )
            })?;
            args.push(Expr::RawString(charset.to_string()));
        } else {
            args.push(Expr::Null);
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name: "CHAR_FUNC".into(),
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
        self.advance(); // WEIGHT_STRING
        self.expect_op("(")?;
        let expr = self.parse_expr(prec::NONE)?;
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
        self.advance(); // POSITION
        self.expect_op("(")?;
        let substr = self.parse_expr(prec::PREDICATE + 1)?;
        self.expect_kw(kw::IN)?;
        let str = self.parse_expr(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::Position {
            substr: Box::new(substr),
            str: Box::new(str),
        })
    }

    /// `SUBSTR`/`SUBSTRING(str, pos[, len])` / `SUBSTR`/`SUBSTRING(str
    /// FROM pos [FOR len])` — read directly from real TiDB's own
    /// hand-written parser (`pkg/parser/expr_cast_parser.go`'s
    /// `parseSubstringFunc`): the `FROM`-based form DESUGARS at parse
    /// time into the SAME comma-separated-args `Expr::Func` shape the
    /// ordinary call already produces (confirmed via `godump restore`:
    /// `SUBSTR('foobarbar' FROM 4)` restores as `SUBSTR('foobarbar', 4)`,
    /// byte-identical to the comma form) — no dedicated AST node needed,
    /// following this session's own established "desugars to an
    /// existing AST shape" pattern. The plain comma form was ALREADY
    /// reachable via the generic non-reserved-keyword function-call
    /// path before this function existed; this REPLACES that generic
    /// dispatch for `SUBSTR`/`SUBSTRING` specifically so the `FROM`/`FOR`
    /// alternative is recognized too, in the SAME function (matching
    /// real TiDB's own `parseSubstringFunc`, which owns both forms).
    /// Whichever length-separator was used for `pos` (`FROM` vs `,`)
    /// MUST be reused for the optional `len` (`FOR` after `FROM`, `,`
    /// after `,`) — real TiDB's own grammar never mixes the two within
    /// one call (confirmed by reading `parseSubstringFunc` directly: the
    /// length separator is chosen from `usesFor`, not re-detected).
    /// `name` is the ORIGINAL keyword spelling, canonically uppercased —
    /// `SUBSTR` stays `SUBSTR`, `SUBSTRING` stays `SUBSTRING` in restore
    /// (confirmed via `godump restore`, NOT normalized to one name).
    pub(crate) fn parse_substring_func(&mut self, name: &str) -> PResult<Expr> {
        self.advance(); // SUBSTR / SUBSTRING
        self.expect_op("(")?;
        let str = self.parse_expr(prec::NONE)?;
        let uses_for = if self.is_kw(kw::FROM) {
            self.advance();
            true
        } else {
            self.expect_op(",")?;
            false
        };
        let pos = self.parse_expr(prec::NONE)?;
        let mut args = vec![str, pos];
        let has_len = if uses_for {
            self.is_kw(kw::FOR)
        } else {
            self.is_op(",")
        };
        if has_len {
            self.advance();
            args.push(self.parse_expr(prec::NONE)?);
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name: tidb_ast::ToSmolStr::to_smolstr(&name),
            args,
            origin_position: 0,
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
        self.advance(); // TRIM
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
                self.parse_expr(prec::NONE)?
            };
            self.expect_kw(kw::FROM)?;
            let expr = self.parse_expr(prec::NONE)?;
            self.expect_op(")")?;
            return Ok(Expr::Trim {
                expr: Box::new(expr),
                remstr: Some(Box::new(remstr)),
                direction: Some(direction),
            });
        }
        let first = self.parse_expr(prec::NONE)?;
        if self.is_kw(kw::FROM) {
            self.advance();
            let expr = self.parse_expr(prec::NONE)?;
            self.expect_op(")")?;
            return Ok(Expr::Trim {
                expr: Box::new(expr),
                remstr: Some(Box::new(first)),
                direction: None,
            });
        }
        self.expect_op(")")?;
        Ok(Expr::Trim {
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
                let fsp = (text.len() - dot - 1).min(6) as u32;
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
    /// — only the exact, case-insensitive strings `"d"`/`"t"`/`"ts"`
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
        if !matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword) {
            return Err(self.err_here("expected an ODBC escape type identifier"));
        }
        let typ = self.bump().text.to_ascii_lowercase();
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
            let value = self.parse_expr(prec::NONE)?;
            self.expect_op("}")?;
            return Ok(Expr::Cast(CastExpr {
                expr: Box::new(value),
                cast_type,
                style,
                array: false,
            }));
        }
        let inner = self.parse_expr(prec::NONE)?;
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
        let mut columns: Vec<tidb_ast::NamePath> = vec![self.parse_name_path()?.into()];
        while self.is_op(",") {
            self.advance();
            columns.push(self.parse_name_path()?.into());
        }
        self.expect_op(")")?;
        self.expect_kw(kw::AGAINST)?;
        self.expect_op("(")?;
        let against = self.parse_expr(prec::PREDICATE + 1)?;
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

    /// A bare identifier is a column reference, or a function call when directly
    /// followed by `(`.
    pub(crate) fn parse_ident_or_func(&mut self) -> PResult<Expr> {
        // A schema-qualified GENERIC function call (`schema.func(...)`)
        // — checked FIRST, before falling through to a plain qualified
        // column reference, since `ident '.' ident` alone is otherwise
        // ambiguous with `table.column` until the 4th token (`(`) is
        // seen — read directly from real TiDB's own
        // `parseIdentOrFuncCall` (`pkg/parser/expr_parser.go`); see
        // `tidb_ast::Expr::GenericFuncCall`'s own doc for the restore
        // asymmetry.
        if self.peek_n(1).kind == TokenKind::Op
            && self.peek_n(1).text == "."
            && matches!(self.peek_n(2).kind, TokenKind::Ident | TokenKind::Keyword)
            && self.peek_n(3).kind == TokenKind::Op
            && self.peek_n(3).text == "("
        {
            let origin_position = self.peek().offset;
            let schema = self.bump().text;
            self.advance(); // .
            let name = self.bump().text;
            self.expect_op("(")?;
            let mut args = Vec::new();
            if !self.is_op(")") {
                args.push(self.parse_expr(prec::NONE)?);
                while self.is_op(",") {
                    self.advance();
                    args.push(self.parse_expr(prec::NONE)?);
                }
            }
            self.expect_op(")")?;
            return Ok(Expr::GenericFuncCall {
                schema: tidb_ast::Name::new(&*schema),
                name: tidb_ast::Name::new(&*name),
                args,
                origin_position,
            });
        }
        if self.peek_n(1).kind == TokenKind::Op && self.peek_n(1).text == "(" {
            return self.parse_named_func();
        }
        // go's yacc: the lexer returns `SQL` as a KEYWORD token (the
        // unreserved class), and the simpleExpr identifier arm takes the
        // lexer's identifier token only -- the SQL keyword never starts a
        // column reference (oracle: `CHAR(233, USING utf8mb4)` errors 1064
        // at the USING token, not at the charset).
        if self.peek().text.eq_ignore_ascii_case("using") {
            return Err(self.err_here(""));
        }
        // Go `parsePrefixKeywordExpr`'s fallback: any keyword that is not a
        // clause keyword and has no syntax of its own starts a column
        // reference, reserved or not (`SHOW DATABASES WHERE database = 'x'`;
        // `SELECT XOR 1` fails at the `1`, not at XOR -- captured from Go).
        Ok(Expr::Column(self.parse_column_ref_path()?))
    }

    /// Builds a (possibly qualified) column-name path directly from raw
    /// token text, with NO `is_reserved` check on ANY segment — mirrors
    /// Go's own `parseColumnRef` (`pkg/parser/expr_parser.go`) exactly:
    /// `col.Name = ast.NewCIStr(first.Lit)`, then on each `.`-continuation
    /// `nextTok := p.next()` unconditionally, no reserved-word gate at all.
    /// This is deliberately NOT `parse_name_path`/`parse_name_or_keyword`
    /// (which DOES check `is_reserved`, correctly, for the many other
    /// identifier positions — table names, aliases, DDL names — that use
    /// Go's own `isIdentLike`/`IsReserved`): those two gates are for
    /// DIFFERENT Go call sites (see `tidb_lexer::reserved`'s own doc), and
    /// `parse_ident_or_func`'s only callers already cleared the ONE gate
    /// that actually applies here (`is_clause_keyword`, or no gate at all
    /// for a `TokenKind::Ident` token) before reaching this point. Reusing
    /// `parse_name_path` here was the exact bug behind `SHOW DATABASES
    /// WHERE Database LIKE '...'` — a real, TiDB-documented query — being
    /// rejected: `Database` passed the clause-keyword gate correctly, then
    /// got rejected AGAIN by `parse_name_or_keyword`'s unrelated
    /// `is_reserved` check, which Go never applies at this point at all.
    fn parse_column_ref_path(&mut self) -> PResult<tidb_ast::NamePath> {
        let mut path = tidb_ast::NamePath::new();
        path.push(crate::normalize_name(&self.bump().text));
        while self.is_op(".")
            && matches!(self.peek_n(1).kind, TokenKind::Ident | TokenKind::Keyword)
        {
            // Same 3-component cap as `parse_name_path` — real TiDB's own
            // `ColumnName` AST has at most schema.table.column.
            if path.len() == 3 {
                return Err(self.err_here("name path has too many components"));
            }
            self.advance(); // '.'
            path.push(crate::normalize_name(&self.bump().text));
        }
        Ok(path)
    }

    /// Parses `name ( arg, ... )` where the current token is the function name.
    pub(crate) fn parse_named_func(&mut self) -> PResult<Expr> {
        // `IN`/`AND`/`OR`/`XOR` are reserved keywords in go's grammar — they
        // NEVER start a function call, so `in(1)`/`and(-1)` are yacc's 1064
        // at the keyword token itself (captured: line 1 column 9 near
        // "in(1)"), not the binder's 1582.
        let upper = crate::ascii_upper(&self.peek().text);
        if self.peek().kind == TokenKind::Keyword
            && matches!(upper.as_bytes(), b"IN" | b"AND" | b"OR" | b"XOR")
        {
            return Err(self.err_here("reserved keyword cannot be used as a function name"));
        }
        // Go `parseScalarFuncCall` routes SYSDATE and CURTIME to
        // `parseDatetimePrecFuncCall`: an integer literal or nothing, so
        // `sysdate(-1)` is 1064 near "-1)".
        if matches!(upper.as_bytes(), b"SYSDATE" | b"CURTIME") {
            return self.parse_datetime_precision_func();
        }
        let origin_position = self.peek().offset;
        // Go master's grammar gives the keyword `NEXTVAL`/`LASTVAL`/`SETVAL`
        // a `TableName` argument (`TableNameExpr`); a quoted
        // `` `lastval` `` is an identifier and an ordinary call, as is an
        // empty `lastval()` (Go's generic call, refused by its arity, 1582).
        let sequence_call = self.peek().kind == TokenKind::Keyword
            && matches!(upper.as_bytes(), b"LASTVAL" | b"NEXTVAL" | b"SETVAL");
        let name = self.bump().text;
        self.expect_op("(")?;
        let mut args = Vec::new();
        if sequence_call && !self.is_op(")") {
            args.push(Expr::TableName(self.parse_table_name()?));
        } else if !self.is_op(")") {
            args.push(self.parse_expr(prec::NONE)?);
        }
        if !args.is_empty() {
            // A sequence call rejects a second argument at the comma.
            if sequence_call && matches!(upper.as_bytes(), b"LASTVAL" | b"NEXTVAL") && self.is_op(",") {
                return Err(self.err_here("sequence function takes one sequence name"));
            }
            let requires_interval = matches!(upper.as_bytes(), b"DATE_ADD" | b"DATE_SUB");
            while self.is_op(",") {
                self.advance();
                // go's DATE_ADD/DATE_SUB production requires the second
                // operand to START with INTERVAL: yacc fails AT the
                // offending token (`date_add(1.25, -3.75)` anchors near
                // "-3.75)"), never after parsing it -- so the lookahead
                // check fires here, before the operand is consumed.
                if requires_interval
                    && !(self.peek().kind == TokenKind::Keyword
                        && self.peek().text.eq_ignore_ascii_case("INTERVAL"))
                {
                    return Err(self.err_here("expected INTERVAL"));
                }
                args.push(self.parse_expr(prec::NONE)?);
            }
        }
        // Functions with a DEDICATED grammar production fail at PARSE time
        // with 1064 when their arity misses, not the binder's 1582: `MID`
        // shares `SUBSTRING`'s 2-3 argument production (captured: `mid()`
        // col 12 near ")", `mid(1)` col 13 near ")"). The error rides the
        // not-yet-consumed `)` token so the rendered position matches Go's
        // boundary byte for byte. Go's `parseScalarFuncCall` accepts an EMPTY
        // argument list for every other name, so `lastval()`, `nextval()` and
        // `interval()` reach the binder's 1582.
        match upper.as_bytes() {
            b"MID" if args.len() != 2 && args.len() != 3 => {
                return Err(self.err_here("MID requires two or three arguments"));
            }
            // The datetime-arithmetic functions have a dedicated grammar
            // production whose second operand MUST be INTERVAL: go's yacc
            // rejects the empty-argument spelling at the `)` boundary.
            b"DATE_ADD" | b"DATE_SUB"
                if args.len() != 2 || !matches!(args[1], Expr::Interval { .. }) =>
            {
                return Err(self.err_here("DATE_ADD/DATE_SUB requires an INTERVAL argument"));
            }
            _ => {}
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name: tidb_ast::Name::new(&*name),
            args,
            origin_position,
        })
    }

    /// Parses the datetime functions whose optional argument is an integer
    /// literal precision. Go's `parseCurrentFunc`/`parseCurDateFunc` and the
    /// `FuncDatetimePrecListOpt` grammar reject expressions such as `-1` or
    /// `1+1` here; routing these names through the generic expression parser
    /// would incorrectly accept them as unary/binary expressions.
    pub(crate) fn parse_datetime_precision_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = self.bump().text;
        self.expect_op("(")?;
        // go's grammar splits this family: CURRENT_TIMESTAMP/LOCALTIME/
        // LOCALTIMESTAMP/CURRENT_TIME/UTC_TIME/UTC_TIMESTAMP/CURTIME accept
        // ONE optional fsp (`now(1)`; a second argument fails AT the comma),
        // but CURRENT_DATE/UTC_DATE/CURRENT_ROLE/CURRENT_USER only have the
        // bare `()` production -- ANY argument fails AT the first argument
        // token (`current_user(1)` anchors col near "1)", not after it).
        if is_datetime_no_arg_func(&name) && !self.is_op(")") {
            return Err(self.err_here("expected )"));
        }
        let mut args = Vec::new();
        if !self.is_op(")") {
            if self.peek().kind != TokenKind::IntLit {
                return Err(self.err_here("expected integer datetime precision"));
            }
            args.push(Expr::Int(tidb_ast::Name::new(&*self.bump().text)));
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name: tidb_ast::Name::new(&*name),
            args,
            origin_position,
        })
    }
}

/// Whether `name` is a scalar function that the lexer classifies as a keyword
/// (so `name(...)` should parse as an ordinary function call). Special-syntax
/// keyword functions (`CAST`, `EXTRACT`, ...) are deliberately excluded.
pub(super) fn is_scalar_kw_func(name: &str) -> bool {
    // `LEFT`/`RIGHT` also start joins, but only in `FROM` context; in an
    // expression they are only functions when directly followed by `(`.
    // `VALUES` is also the `INSERT ... VALUES` clause keyword, but that's
    // parsed at the statement level, never through expression parsing, so
    // there's no ambiguity with `VALUES(col)` inside an `ON DUPLICATE KEY
    // UPDATE` assignment.
    matches!(
        crate::ascii_upper(&name).as_bytes(),
        b"IF" | b"COALESCE"
            | b"LEFT"
            | b"RIGHT"
            | b"MID"
            | b"VALUES"
            | b"YEAR"
            | b"MONTH"
            | b"DAY"
            | b"QUARTER"
            | b"HOUR"
            | b"MINUTE"
            | b"SECOND"
            | b"DATE_ADD"
            | b"DATE_SUB"
            | b"LOG"
            | b"NOW"
            // `CURRENT_TIMESTAMP` also has a special no-parens grammar form
            // (see the `TokenKind::Keyword` literal match below), but is
            // just as often written `CURRENT_TIMESTAMP(...)` — both need to
            // reach the SAME `Expr::Func` shape, confirmed via
            // `godump restore`: `current_timestamp` (no parens) restores as
            // `CURRENT_TIMESTAMP()`, identical to the parenthesized form.
            | b"CURRENT_TIMESTAMP"
            // `TRUNCATE` is also the `TRUNCATE TABLE` statement keyword, but
            // that's parsed at the statement level, never through expression
            // parsing — confirmed real MySQL/TiDB also allows it as an
            // ordinary function here (`pkg/parser/digester_test.go`:
            // `select truncate(1, 2)`), unlike `ROUND`/`CEIL`/`FLOOR`, which
            // aren't lexer keywords at all and need no entry here.
            | b"TRUNCATE"
            // `CURDATE`/`CURTIME` are lexer keywords but, UNLIKE
            // `CURRENT_DATE`/`CURRENT_TIME`/`UTC_DATE`/`UTC_TIME`/
            // `UTC_TIMESTAMP` below, have NO bare no-parens grammar form —
            // confirmed via `godump restore`: bare `curdate` parses as an
            // ordinary (unqualified) COLUMN reference, not a function call
            // (the same pre-existing b"reserved keyword as identifier" gap
            // bare `now` hits, left alone — not this crate's concern here).
            | b"CURTIME"
            // `CURRENT_DATE`/`CURRENT_TIME`/`UTC_DATE`/`UTC_TIME`/
            // `UTC_TIMESTAMP`/`CURRENT_ROLE` all have a bare no-parens
            // form too (each gets its own arm in the `TokenKind::Keyword`
            // literal match below, alongside `CURRENT_TIMESTAMP`) but are
            // just as often written with `()` — both forms need to reach
            // here.
            | b"CURRENT_DATE"
            | b"CURRENT_TIME"
            | b"UTC_DATE"
            | b"UTC_TIME"
            | b"UTC_TIMESTAMP"
            | b"CURRENT_ROLE"
            | b"LOCALTIME"
            | b"LOCALTIMESTAMP"
            | b"CURRENT_USER"
            // `COLLATION` is a lexer keyword (matching real TiDB) that
            // otherwise falls through `parse_prefix`'s keyword-in-
            // expression catch-all with no function-call treatment at
            // all. Restore/evaluation are both `Unsupported` beyond this
            // parse-time recognition (`tidb_expr::func` has no dispatch
            // entry for it), matching the established "parse and restore
            // only" pattern many other functions here already follow —
            // but PARSING at least, which this generic `parse_named_func`
            // call already gets for free, is real restore-fidelity
            // coverage on its own. (`WEIGHT_STRING` used to be listed
            // here too, but has its OWN dedicated dispatch now — see
            // `Parser::parse_weight_string`'s own doc — since its `AS
            // {CHAR|BINARY}(N)` clause needs a genuinely different parse
            // shape this generic comma-arg path can't produce.)
            | b"COLLATION"
    )
}

fn is_interval_unit(unit: &str) -> bool {
    matches!(
        crate::ascii_upper(&unit).as_bytes(),
        b"MICROSECOND"
            | b"SECOND"
            | b"MINUTE"
            | b"HOUR"
            | b"DAY"
            | b"WEEK"
            | b"MONTH"
            | b"QUARTER"
            | b"YEAR"
            | b"SECOND_MICROSECOND"
            | b"MINUTE_MICROSECOND"
            | b"MINUTE_SECOND"
            | b"HOUR_MICROSECOND"
            | b"HOUR_SECOND"
            | b"HOUR_MINUTE"
            | b"DAY_MICROSECOND"
            | b"DAY_SECOND"
            | b"DAY_MINUTE"
            | b"DAY_HOUR"
            | b"YEAR_MONTH"
            | b"SQL_TSI_SECOND"
            | b"SQL_TSI_MINUTE"
            | b"SQL_TSI_HOUR"
            | b"SQL_TSI_DAY"
            | b"SQL_TSI_WEEK"
            | b"SQL_TSI_MONTH"
            | b"SQL_TSI_QUARTER"
            | b"SQL_TSI_YEAR"
    )
}

/// Whether `name`'s go grammar has ONLY the bare `()` call form (no fsp
/// production at all): any argument fails AT the first argument token.
/// Oracle-pinned: `utc_date(1)` anchors near "1)", `current_user(1)` near
/// "1)", while `current_time(1)` evaluates and `current_time(1, 2)` fails
/// AT the comma.
pub(super) fn is_datetime_no_arg_func(name: &str) -> bool {
    matches!(
        crate::ascii_upper(&name).as_bytes(),
        b"CURRENT_DATE" | b"UTC_DATE" | b"CURRENT_ROLE" | b"CURRENT_USER"
    )
}

/// Whether `name(...)` uses Go's optional integer precision grammar instead
/// of the generic expression-list grammar. Keep this separate from
/// [`is_scalar_kw_func`] so ordinary scalar functions still accept arbitrary
/// expression arguments.
pub(super) fn is_datetime_precision_func(name: &str) -> bool {
    matches!(
        crate::ascii_upper(&name).as_bytes(),
        b"CURRENT_TIMESTAMP"
            | b"CURRENT_DATE"
            | b"CURRENT_TIME"
            | b"UTC_DATE"
            | b"UTC_TIME"
            | b"UTC_TIMESTAMP"
            | b"CURRENT_ROLE"
            | b"CURRENT_USER"
            | b"LOCALTIME"
            | b"LOCALTIMESTAMP"
            | b"CURTIME"
    )
}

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

//! The expression parser: precedence climbing over the exact precedence
//! table from `pkg/parser/prec.go` (see [`crate::prec`]), covering columns,
//! variables, literals, unary/binary operators, function calls, aggregates,
//! `GROUP_CONCAT`, window functions (the ranking functions `ROW_NUMBER`/
//! `RANK`/`DENSE_RANK`; the frame-based window aggregates `COUNT`/`SUM`/
//! `AVG`/`MAX`/`MIN` — `parse_aggregate` itself detects a trailing `OVER`
//! and dispatches to `Expr::Window`; the "value function" family
//! `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`/`LAG`/`LEAD`; and the
//! "distribution function" family `NTILE`/`PERCENT_RANK`/`CUME_DIST`,
//! each with its own arity parsed by `parse_window_func` — all sharing
//! `parse_over_clause`/`parse_window_def_body` for the `OVER (...)` clause
//! itself (including named-window references and `ROWS`/`RANGE` explicit
//! frames); see
//! [`tidb_ast::Expr::Window`]'s own doc for the exact scope), and the
//! `IN`/`BETWEEN`/`LIKE`/`IS` predicates. Called from `crate::ddl`,
//! `crate::dml`, and `crate::select`
//! wherever an expression is expected (`WHERE`, `DEFAULT`, assignment
//! values, select
//! fields, ...).

use tidb_ast::{
    BinaryOp, BitLiteralValue, CastExpr, CastStyle, CastType, Expr, FrameBound, FrameKind,
    GetFormatSelector, IsTarget, MatchModifier, SysVarScope, TrimDirection, UnaryOp,
    WeightStringType, WindowDef, WindowFrame, WindowOver, WindowSpec,
};
use tidb_lexer::kw;
use tidb_lexer::{canonical_legacy_charset, TokenKind};

use crate::{prec, PResult, Parser};

mod func;
use func::Interval;
mod keyword;
mod predicate;
mod window;

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_expression(&mut self, min_prec: u8) -> PResult<Expr> {
        // Go's recursive parser runs on a growing goroutine stack. Keep the
        // same nesting limits on Rust's fixed-size caller stack.
        tidb_goruntime::proc::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
            self.parse_expr_inner(min_prec)
        })
    }

    fn parse_expr_inner(&mut self, min_prec: u8) -> PResult<Expr> {
        // Which production `left` is (`parser.y`'s Expression, BoolPri,
        // PredicateExpr, BitExpr, SimpleExpr), as the tightest operator that
        // may take it as its left operand: `1 in (1) + 1` is no sum, a
        // predicate being no BitExpr. Under HIGH_NOT_PRECEDENCE, NOT is `!`, a
        // SimpleExpr.
        let (left, level) = match self.peek().keyword {
            kw::NOT if !self.high_not_precedence => (self.parse_prefix_expr(min_prec)?, prec::NOT),
            kw::MATCH => (self.parse_prefix_expr(min_prec)?, prec::NOT),
            kw::INTERVAL => match self.parse_interval(min_prec >= prec::UNARY)? {
                Interval::Call(call) => (call, u8::MAX),
                Interval::Value(interval) => (self.parse_interval_plus(interval)?, prec::ADD_SUB),
            },
            _ => {
                let variable = self.peek().kind == TokenKind::UserVar;
                let operand = self.parse_prefix_expr(min_prec)?;
                if variable && matches!(operand, Expr::Assign { .. }) {
                    // An Expression, which holds every operator that follows.
                    return Ok(operand);
                }
                (operand, u8::MAX)
            }
        };
        self.parse_infix_expr(left, level, min_prec)
    }

    /// The operators that follow `left`; `level` as in [`Self::parse_expr_inner`].
    fn parse_infix_expr(&mut self, mut left: Expr, mut level: u8, min_prec: u8) -> PResult<Expr> {
        loop {
            // Keyword predicates: IN / LIKE / BETWEEN / IS, and NOT-prefixed
            // predicates, all at the predicate/comparison precedence levels.
            if self.is_kw(kw::NOT)
                && (self.is_kw_at(1, kw::IN)
                    || self.is_kw_at(1, kw::LIKE)
                    || self.is_kw_at(1, kw::ILIKE)
                    || self.is_kw_at(1, kw::BETWEEN)
                    || self.is_kw_at(1, kw::REGEXP)
                    || self.is_kw_at(1, kw::RLIKE))
            {
                if level <= prec::PREDICATE || min_prec > prec::PREDICATE {
                    break;
                }
                self.advance(); // NOT
                left = self.parse_predicate(left, true)?;
                level = prec::PREDICATE;
                continue;
            }
            if self.is_kw(kw::NOT) && min_prec <= prec::PREDICATE && level > prec::PREDICATE {
                // Go shifts NOT before discovering that the following token
                // cannot complete a NOT IN/LIKE/BETWEEN/REGEXP predicate.
                // Consume it so the reported yacc boundary belongs to the
                // actual unexpected token, not to NOT itself.
                self.advance();
                return Err(self.err_here("expected a predicate after NOT"));
            }
            if self.is_kw(kw::IN)
                || self.is_kw(kw::LIKE)
                || self.is_kw(kw::ILIKE)
                || self.is_kw(kw::BETWEEN)
                || self.is_kw(kw::REGEXP)
                || self.is_kw(kw::RLIKE)
            {
                if level <= prec::PREDICATE || min_prec > prec::PREDICATE {
                    break;
                }
                left = self.parse_predicate(left, false)?;
                level = prec::PREDICATE;
                continue;
            }
            if self.is_kw(kw::IS) {
                if level < prec::COMPARISON || min_prec > prec::COMPARISON {
                    break;
                }
                let (expr, chainable) = self.parse_is_expr(left)?;
                left = expr;
                // `IS [NOT] NULL` is a BoolPri, `IS [NOT] TRUE/FALSE/UNKNOWN`
                // an Expression.
                level = if chainable { prec::COMPARISON } else { prec::NOT };
                continue;
            }
            // `expr COLLATE CollationName`, which chains.
            if self.is_kw(kw::COLLATE) {
                if level < prec::COLLATE || min_prec > prec::COLLATE {
                    break;
                }
                self.advance(); // COLLATE
                let collation = self.parse_collation_name()?.to_owned();
                left = Expr::Collate {
                    expr: Box::new(left),
                    collation,
                };
                continue;
            }
            // `expr -> path` / `expr ->> path` — JSON extraction, DESUGARS
            // at parse time to `JSON_EXTRACT(expr, path)` /
            // `JSON_UNQUOTE(JSON_EXTRACT(expr, path))` — real TiDB's own
            // grammar has no dedicated AST node for this operator at all
            // (`pkg/parser/expr_parser.go`'s `case jss, juss:` builds a
            // plain `FuncCallExpr`), matching the SAME "operator desugars
            // to a function-call AST shape" precedent
            // `fold_interval_arith`'s own doc already established for
            // `date_expr +/- INTERVAL`. Needs NO new evaluation code:
            // `JSON_EXTRACT`/`JSON_UNQUOTE` are unrecognized function
            // names to `tidb_expr::eval_func`'s own existing wildcard,
            // which already returns `Unsupported` (this crate has no
            // JSON value domain yet). ONLY valid when the left operand is
            // a BARE COLUMN reference (confirmed via `godump restore`:
            // `(a+b)->'$.x'` is a genuine `ParseError` — real TiDB's own
            // grammar restricts this to `SimpleIdent`, not arbitrary
            // `SimpleExpr`) — if `left` isn't a column, this deliberately
            // does NOT consume the operator, so the surrounding
            // expression falls through to whatever generic "unexpected
            // token" error real TiDB would ALSO give there. Binds at the
            // SAME tight precedence as `COLLATE` (confirmed: `pkg/parser/
            // expr_parser.go` uses `precCollate` for both). The right
            // side MUST be a plain string-literal token (real grammar,
            // not a full sub-expression — confirmed via `godump restore`:
            // `a->(1+1)` is a genuine `ParseError`).
            if (self.is_op("->") || self.is_op("->>")) && matches!(left, Expr::Column(_)) {
                if level < prec::COLLATE || min_prec > prec::COLLATE {
                    break;
                }
                let unquote = self.is_op("->>");
                self.advance();
                if self.peek().kind != TokenKind::Str {
                    return Err(
                        self.err_here("-> requires a string literal JSON path on the right side")
                    );
                }
                let path = Expr::String(self.bumped_string());
                let extract = Expr::Func {
                    name: "json_extract".into(),
                    args: vec![left, path],
                    origin_position: 0,
                };
                left = if unquote {
                    Expr::Func {
                        name: "json_unquote".into(),
                        args: vec![extract],
                        origin_position: 0,
                    }
                } else {
                    extract
                };
                continue;
            }
            // `expr MEMBER OF (array)` — see `tidb_ast::Expr::MemberOf`'s
            // own doc. `tidb_lexer` already merges `MEMBER OF` into ONE
            // keyword token (the SAME `AS OF`-style two-word merge —
            // confirmed via a direct `tidb_lexer::Lexer` probe, not
            // assumed, matching the lesson from `AS OF TIMESTAMP`'s own
            // implementation). Binds at `prec::PREDICATE` (matching real
            // TiDB's own `precPredicate`); `array` parses at
            // `prec::UNARY` (real TiDB's own `SimpleExpr` restriction —
            // confirmed via `godump restore`: `MEMBER OF(1 OR 2)` is a
            // genuine `ParseError`), while `left` (the candidate element)
            // has no type restriction at all, unlike `->`/`->>` just
            // above.
            if self.is_kw(kw::MEMBER_OF) {
                if level <= prec::PREDICATE || min_prec > prec::PREDICATE {
                    break;
                }
                self.advance();
                self.expect_op("(")?;
                let array = self.parse_expression(prec::UNARY)?;
                self.expect_op(")")?;
                left = Expr::MemberOf {
                    expr: Box::new(left),
                    array: Box::new(array),
                };
                level = prec::PREDICATE;
                continue;
            }

            // Under `PIPES_AS_CONCAT` the scanner keeps Go's `pipes` token,
            // which `pkg/parser/expr_parser.go:216` compiles to a `CONCAT()`
            // CALL rather than a `BinaryExpr` -- at `precConcat`, well above
            // the `precOr` the same spelling carries by default.
            if self.pipes_as_concat && self.is_op("||") {
                if prec::CONCAT < min_prec || level < prec::CONCAT {
                    break;
                }
                self.advance();
                let right = self.parse_expression(prec::CONCAT + 1)?; // left-associative
                left = Expr::Func {
                    name: "concat".into(),
                    args: vec![left, right],
                    origin_position: 0,
                };
                level = prec::CONCAT;
                continue;
            }

            // Standard binary operators.
            let Some((op, p)) = self.infix_op() else {
                break;
            };
            if p < min_prec || p > level {
                break;
            }
            self.advance(); // operator
            level = p;

            // `expr <cmp> ANY|SOME|ALL (subquery)` at comparison precedence.
            if p == prec::COMPARISON
                && (self.is_kw(kw::ALL)
                    || ((self.is_kw(kw::ANY) || self.is_kw(kw::SOME)) && self.is_op_at(1, "(")))
            {
                let all = self.is_kw(kw::ALL);
                self.advance(); // ANY / SOME / ALL
                let subquery = self.parse_query_subquery()?;
                left = Expr::CompareSubquery {
                    op,
                    left: Box::new(left),
                    all,
                    subquery,
                };
                continue;
            }

            // `BitExpr '+' "INTERVAL" Expression TimeUnit`, and `-`: Go's
            // DATE_ADD and DATE_SUB.
            if matches!(op, BinaryOp::Plus | BinaryOp::Minus) && self.is_kw(kw::INTERVAL) {
                match self.parse_interval(false)? {
                    Interval::Value(interval) => {
                        left = date_arith(op, left, interval);
                        // The time unit ends the BitExpr: any operator of one
                        // may follow, `a + INTERVAL 1 DAY * 2` too.
                        level = prec::BIT_XOR;
                    }
                    Interval::Call(call) => {
                        let right = self.parse_infix_expr(call, u8::MAX, p + 1)?;
                        left = Expr::Binary(op, Box::new(left), Box::new(right));
                    }
                }
                continue;
            }

            // `BoolPri CompareOp singleAtIdentifier assignmentEq PredicateExpr`.
            let right = if p == prec::COMPARISON && self.peek().kind == TokenKind::UserVar {
                let var = self.parse_user_var(Some(prec::PREDICATE))?;
                let assigned = matches!(var, Expr::Assign { .. });
                self.parse_infix_expr(var, if assigned { prec::PREDICATE } else { u8::MAX }, prec::PREDICATE)?
            } else {
                self.parse_expression(p + 1)? // left-associative
            };
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    /// The rest of `"INTERVAL" Expression TimeUnit '+' BitExpr`.
    fn parse_interval_plus(&mut self, interval: Expr) -> PResult<Expr> {
        self.expect_op("+")?;
        let date = self.parse_expression(prec::ADD_SUB + 1)?;
        Ok(date_arith(BinaryOp::Plus, date, interval))
    }

    /// Returns the binary operator and its precedence for the current token,
    /// mirroring `tokenPrecedence` + `tokenToOp` in `pkg/parser/prec.go`.
    fn infix_op(&self) -> Option<(BinaryOp, u8)> {
        let t = self.peek();
        match t.kind {
            TokenKind::Op => match t.text.as_ref() {
                "|" => Some((BinaryOp::BitOr, prec::BIT_OR)),
                "&" => Some((BinaryOp::BitAnd, prec::BIT_AND)),
                "^" => Some((BinaryOp::BitXor, prec::BIT_XOR)),
                "<<" => Some((BinaryOp::LeftShift, prec::SHIFT)),
                ">>" => Some((BinaryOp::RightShift, prec::SHIFT)),
                "+" => Some((BinaryOp::Plus, prec::ADD_SUB)),
                "-" => Some((BinaryOp::Minus, prec::ADD_SUB)),
                "*" => Some((BinaryOp::Mul, prec::MUL_DIV)),
                "/" => Some((BinaryOp::Div, prec::MUL_DIV)),
                "%" => Some((BinaryOp::Mod, prec::MUL_DIV)),
                "=" => Some((BinaryOp::Eq, prec::COMPARISON)),
                "<=>" => Some((BinaryOp::NullEq, prec::COMPARISON)),
                ">=" => Some((BinaryOp::Ge, prec::COMPARISON)),
                ">" => Some((BinaryOp::Gt, prec::COMPARISON)),
                "<=" => Some((BinaryOp::Le, prec::COMPARISON)),
                "<" => Some((BinaryOp::Lt, prec::COMPARISON)),
                "!=" | "<>" => Some((BinaryOp::Ne, prec::COMPARISON)),
                "&&" => Some((BinaryOp::LogicAnd, prec::AND)),
                "||" => Some((BinaryOp::LogicOr, prec::OR)), // default mode: pipes-as-or
                _ => None,
            },
            TokenKind::Keyword => match t.keyword {
                kw::OR => Some((BinaryOp::LogicOr, prec::OR)),
                kw::XOR => Some((BinaryOp::LogicXor, prec::XOR)),
                kw::AND => Some((BinaryOp::LogicAnd, prec::AND)),
                kw::DIV => Some((BinaryOp::IntDiv, prec::MUL_DIV)),
                kw::MOD => Some((BinaryOp::Mod, prec::MUL_DIV)),
                _ => None,
            },
            _ => None,
        }
    }

    pub(crate) fn parse_prefix_expr(&mut self, min_prec: u8) -> PResult<Expr> {
        let pos = self.pos;
        let t = &self.toks[pos];
        let offset = t.offset;
        match t.kind {
            TokenKind::Op if t.text == "?" => {
                self.advance();
                Ok(Expr::ParamMarker {
                    offset,
                    order: self.next_param_marker_position(),
                    state: tidb_ast::ParamSlot::default(),
                    projection_offset: 0,
                })
            }
            TokenKind::IntLit => Ok(Expr::Int(tidb_ast::Name::new(&*self.bump().text))),
            TokenKind::DecLit => Ok(Expr::Decimal(tidb_ast::Name::new(&*self.bump().text))),
            TokenKind::FloatLit => {
                self.advance();
                let text = &self.toks[pos].text;
                let f = text
                    .parse::<f64>()
                    .map_err(|_| self.err_here("invalid float literal"))?;
                // Rust's own float parser saturates an overflowing literal
                // (e.g. `1e400`) to infinity rather than erroring. Real TiDB
                // rejects it at PARSE time through the typed
                // `ErrIllegalValueForType` (1367, SQLSTATE 22007) —
                // `insert into t values (1e400)` answers `Illegal double
                // '1e400' value found during parsing`, not yacc's 1064 — so
                // the refusal must carry the errno, not the grammar error
                // (the boundary is exactly `f64::MAX`, `1.7976931348623157e308`
                // parses, `1.8e308` doesn't).
                if !f.is_finite() {
                    return Err(self.err_coded(
                        &tidb_parser_types::parser_types_errors::ERR_ILLEGAL_VALUE_FOR_TYPE,
                        &format!("Illegal double '{text}' value found during parsing"),
                    ));
                }
                Ok(Expr::Float(f))
            }
            TokenKind::HexLit => {
                let digits = hex_literal_digits(&t.text);
                self.advance();
                Ok(Expr::Hex(digits))
            }
            TokenKind::BitLit => {
                let digits = bit_literal_digits(&t.text);
                self.advance();
                Ok(Expr::Bit(digits))
            }
            // MySQL/TiDB concatenates adjacent bare string-literal tokens:
            // `'a' 'b'` parses as the SINGLE value `'ab'`, no operator
            // between them (read directly from `pkg/parser/expr_parser.go`'s
            // `parseLiteral`, `case stringLit:` — `for p.peek().Tp ==
            // stringLit { val += p.next().Lit }`). Each token's OWN escapes
            // are decoded independently before concatenating (mirrors Go's
            // `Lit` already being per-token-decoded) — confirmed via
            // `godump restore` that a literal space token folded in this
            // way contributes its own character, not a separator (`'a' ' '
            // 'b'` restores as `'a b'`). This applies ONLY to plain,
            // un-introduced string tokens: an `N'...'`/`_charset'...'`
            // literal is a genuinely different token/parse path (not
            // `TokenKind::Str`) that this loop never reaches, so a
            // following bare string token there is left for the caller's
            // own implicit-alias parsing instead (confirmed via `godump
            // restore`: `N'a' 'b'` restores as `_UTF8'a' AS \`b\``, NOT a
            // concatenation) — real TiDB's own behavior exactly, since its
            // `case stringLit:` arm is likewise never reached for an
            // `N`/charset-introduced literal either.
            TokenKind::Str => {
                let mut val = self.decode_string(&t.text);
                self.advance();
                let first_len = val.len();
                let mut concatenated = false;
                while self.peek().kind == TokenKind::Str {
                    concatenated = true;
                    val.push_str(&self.decode_string(&self.peek().text));
                    self.advance();
                }
                self.string_projection_offset = concatenated.then_some(first_len);
                Ok(Expr::String(val))
            }
            // `_charset'x'` / `N'x'` / `n'x'` — a character-set-introduced
            // string/hex/bit literal (see
            // `tidb_lexer::TokenKind::CharsetIntroducer` and
            // `tidb_ast::Expr::CharsetString`'s own docs). Real TiDB's own
            // grammar requires one of those literal forms immediately after
            // the introducer — confirmed via `godump restore` that a bare
            // `_latin1` with nothing following is a genuine `ParseError`
            // there too (the LEXER itself recognizes the introducer
            // unconditionally, regardless of what follows; only the GRAMMAR
            // enforces the following literal). No adjacent-
            // string-literal concatenation here (unlike the plain
            // `TokenKind::Str` case above) — confirmed via `godump
            // restore` that `_latin1'a' 'b'` does NOT concatenate,
            // restoring as `_LATIN1'a' AS \`b\`` instead (the bare `'b'`
            // token is left for the caller's own implicit-alias parsing).
            TokenKind::CharsetIntroducer => {
                self.advance();
                let text = &self.toks[pos].text;
                // The scanner recognizes every name in TiDB's charset table,
                // but Go's `parseCharsetIntroducer` immediately validates it
                // through `charset.GetDefaultCollationLegacy`. Keep that
                // narrower parser boundary: GBK/UJIS/other registered legacy
                // names are lexer tokens but unsupported introducers.
                let charset = canonical_legacy_charset(text).ok_or_else(|| {
                    // go raises the unsupported introducer as the CLASSED
                    // terror `ErrUnknownCharacterSet` (1115), not as a 1064
                    // syntax error wrapping the coded text.
                    self.err_coded(
                        &tidb_ast::ast_errors::ERR_UNKNOWN_CHARACTER_SET,
                        &format!("Unsupported character introducer: '{text}'"),
                    )
                })?;
                // Go preserves the canonical lowercase name for an explicit
                // `_charset` introducer, while national strings (`N'...'`)
                // restore with their fixed `UTF8` spelling.
                let restored_charset = if text.eq_ignore_ascii_case("N") {
                    "UTF8".to_owned()
                } else {
                    charset.to_owned()
                };
                match self.peek().kind {
                    // Go's UNDERSCORE_CHARSET production accepts a string, hex
                    // or bit literal after the introducer. A hex or bit
                    // literal stays one, whose charset is a property of its
                    // type: in a numeric context it is still its number, and
                    // its bytes need not be valid in the charset.
                    TokenKind::Str => {
                        let value = self.bumped_string();
                        Ok(Expr::CharsetString {
                            charset: restored_charset,
                            value,
                        })
                    }
                    TokenKind::HexLit => {
                        let digits = hex_literal_digits(&self.peek().text);
                        self.advance();
                        Ok(introduced(charset, restored_charset, Expr::Hex(digits)))
                    }
                    TokenKind::BitLit => {
                        let value = Expr::Bit(bit_literal_digits(&self.peek().text));
                        self.advance();
                        Ok(introduced(charset, restored_charset, value))
                    }
                    _ => Err(self.err_here("expected a string, hex, or bit literal")),
                }
            }
            TokenKind::BuiltinFunc => self.parse_builtin_func(),
            TokenKind::Keyword => self.parse_keyword_expr(min_prec),
            TokenKind::Op => match t.text.as_ref() {
                "(" => {
                    // `(SELECT ...)` / `(WITH ... SELECT ...)` is a scalar
                    // subquery; otherwise a parenthesized expression OR —
                    // if a comma follows the first element — the SAME
                    // bare row-constructor shape `parse_row_constructor`'s
                    // own `ROW(...)` form builds (see `tidb_ast::Expr::Row`'s
                    // own doc: `(1)` stays `Paren`, `(1,2)` becomes `Row`,
                    // both source syntaxes restore identically to
                    // `ROW(...)`). The `WITH` alternative here mirrors
                    // `EXISTS`/`ANY`/`SOME`/`ALL`'s own subquery position,
                    // which needs no lookahead (they dispatch to
                    // `parse_query_subquery` unconditionally).
                    if self.starts_subquery() {
                        // Scalar subqueries use the complete query envelope,
                        // just like `IN`/`EXISTS`: a top-level UNION body is
                        // valid here in TiDB's source grammar and must not be
                        // prematurely narrowed to `SelectStmt`.
                        let sub = self.parse_query_subquery()?;
                        Ok(Expr::Subquery(sub))
                    } else {
                        self.advance();
                        let mut values = self.parse_expr_list()?;
                        self.expect_op(")")?;
                        Ok(if values.len() == 1 {
                            Expr::Paren(Box::new(values.remove(0)))
                        } else {
                            Expr::Row(values)
                        })
                    }
                }
                "{" => self.parse_odbc_escape(),
                "+" => self.unary(UnaryOp::Plus),
                "-" => self.unary(UnaryOp::Minus),
                "~" => self.unary(UnaryOp::BitNeg),
                "!" => self.unary(UnaryOp::Not),
                _ => Err(self.err_here("unexpected operator in expression")),
            },
            TokenKind::Ident => self.parse_ident_or_func(),
            // `singleAtIdentifier assignmentEq Expression` is an Expression.
            TokenKind::UserVar => self.parse_user_var((min_prec <= prec::NOT).then_some(prec::NONE)),
            _ => Err(self.err_here("unexpected token in expression")),
        }
    }

    /// A variable, or its assignment where one may stand, of a value of at
    /// least the precedence `assigned`.
    fn parse_user_var(&mut self, assigned: Option<u8>) -> PResult<Expr> {
        let var = self.parse_variable(&self.peek().text);
        self.advance();
        let var = var.ok_or_else(|| self.err_here("malformed variable"))?;
        match (var, assigned) {
            (Expr::UserVar(name), Some(min_prec)) if self.is_op(":=") => {
                self.advance();
                Ok(Expr::Assign {
                    name,
                    value: Box::new(self.parse_expression(min_prec)?),
                })
            }
            (var, _) => Ok(var),
        }
    }

    /// Unary `+ - ~ !` bind at `precUnary` (see `parseUnaryOp`).
    fn unary(&mut self, op: UnaryOp) -> PResult<Expr> {
        self.advance();
        let e = self.parse_expression(prec::UNARY)?;
        Ok(Expr::Unary(op, Box::new(e)))
    }
}

/// `date + INTERVAL ...` and `date - INTERVAL ...`.
fn date_arith(op: BinaryOp, date: Expr, interval: Expr) -> Expr {
    Expr::Func {
        name: if op == BinaryOp::Plus { "DATE_ADD".into() } else { "DATE_SUB".into() },
        args: vec![date, interval],
        origin_position: 0,
    }
}

/// The canonical digits of a hexadecimal literal, which the lexer has
/// validated: lowercase, and an even number of them.
fn hex_literal_digits(text: &str) -> tidb_ast::Name {
    let digits = text.strip_prefix("0x").unwrap_or_else(|| text[1..].trim_matches('\''));
    let mut lower = tidb_ast::NameBuilder::with_capacity(digits.len() + 1);
    if !digits.len().is_multiple_of(2) {
        lower.push('0');
    }
    for digit in digits.chars() {
        lower.push(digit.to_ascii_lowercase());
    }
    lower.finish()
}

/// The hex or bit literal `value` after an introducer. `_binary` gives it the
/// type it has without one.
fn introduced(charset: &str, restored_charset: String, value: Expr) -> Expr {
    if charset == "binary" {
        return value;
    }
    Expr::CharsetBinary {
        charset: restored_charset,
        value: Box::new(value),
    }
}

/// Extracts the exact bit digits from `0b101` / `b'0101'` syntax.
///
/// Go parses those digits into `ceil(len/8)` bytes before attaching the value
/// to the AST. Leading zeroes therefore determine byte width and cannot be
/// discarded here. Canonical restore trims them later via
/// [`BitLiteralValue::restored_digits`].
fn bit_literal_digits(text: &str) -> BitLiteralValue {
    let digits = if let Some(rest) = text.strip_prefix("0b").or_else(|| text.strip_prefix("0B")) {
        rest
    } else {
        // b'..' / B'..'
        text[1..].trim_matches('\'')
    };
    BitLiteralValue::from_digits(digits)
}

impl<'sql> Parser<'sql> {
    /// Parses a variable token's text (`@name`, `@@name`, `@@scope.name`) into the
    /// AST. Returns `None` for shapes this phase does not model (e.g. quoted names).
    fn parse_variable(&self, text: &str) -> Option<Expr> {
        if let Some(rest) = text.strip_prefix("@@") {
            let (scope, name) = self.parse_system_variable(rest);
            return Some(Expr::SysVar { scope, name });
        }
        let name = text.strip_prefix('@')?;
        Some(Expr::UserVar(self.decode_variable_name(name)))
    }

    /// Go `SystemVariable`: the scope and the lowercase name of `body`, the
    /// text after `@@`. Go's scanner has removed the quotes by then, so a
    /// scope inside them counts too.
    pub(crate) fn parse_system_variable(&self, body: &str) -> (Option<SysVarScope>, String) {
        let split = |text: &str| -> (Option<SysVarScope>, usize) {
            let Some((prefix, _)) = text.split_once('.') else {
                return (None, 0);
            };
            let scope = if prefix.eq_ignore_ascii_case("global") {
                SysVarScope::Global
            } else if prefix.eq_ignore_ascii_case("session") || prefix.eq_ignore_ascii_case("local") {
                SysVarScope::Session
            } else if prefix.eq_ignore_ascii_case("instance") {
                SysVarScope::Instance
            } else {
                return (None, 0);
            };
            (Some(scope), prefix.len() + 1)
        };
        let (scope, mut name) = if body.starts_with(['`', '\'', '"']) {
            let mut name = self.decode_variable_name(body);
            let (scope, start) = split(&name);
            name.drain(..start);
            (scope, name)
        } else {
            let (scope, start) = split(body);
            (scope, self.decode_variable_name(&body[start..]))
        };
        name.make_ascii_lowercase();
        (scope, name)
    }

    fn decode_variable_name(&self, raw: &str) -> String {
        if matches!(raw.as_bytes().first(), Some(b'\'') | Some(b'"')) {
            self.decode_string(raw)
        } else if raw.starts_with('`') {
            tidb_lexer::unquote_backticks(raw, self.charset_client).into_owned()
        } else {
            raw.to_string()
        }
    }
}

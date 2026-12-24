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

//! The `IN` / `BETWEEN` / `LIKE` / `REGEXP` / `IS` predicates, mirroring Go's
//! `PredicateExpr` production family in `pkg/parser/parser.y`.

use super::*;
use tidb_lexer::kw;

impl<'sql> Parser<'sql> {
    // ---- predicates ----

    pub(crate) fn parse_predicate(&mut self, left: Expr, not: bool) -> PResult<Expr> {
        if self.is_kw(kw::IN) {
            self.advance();
            // `IN ((SELECT ...))` is a list of one subquery, as in Go, whose
            // rewriter reads it as `IN (SELECT ...)`.
            let one_wrapped = self.open_parens_len() > 1
                && self
                    .matching_paren_offset(1)
                    .is_some_and(|close| self.is_op_at(close + 1, ")"));
            if self.starts_subquery() && !one_wrapped {
                return Ok(Expr::InSubquery {
                    expr: Box::new(left),
                    subquery: self.parse_query_subquery()?,
                    not,
                });
            }
            self.expect_op("(")?;
            let mut list = vec![self.parse_expr(prec::NONE)?];
            while self.is_op(",") {
                self.advance();
                list.push(self.parse_expr(prec::NONE)?);
            }
            self.expect_op(")")?;
            Ok(Expr::In {
                expr: Box::new(left),
                list,
                not,
            })
        } else if self.is_kw(kw::LIKE) || self.is_kw(kw::ILIKE) {
            let ilike = self.is_kw(kw::ILIKE);
            self.advance();
            // The pattern is a `SimpleExpr`, NOT a `bit_expr` — the source
            // production is `BitExpr LikeOrNotOp SimpleExpr
            // LikeEscapeOpt`, and `pkg/parser/expr_parser.go`'s
            // `parseLikeExpr` renders that as `parseExpression(precUnary)`
            // with the note "precUnary excludes all binary arithmetic/
            // bitwise operators". A binary operator after the pattern has no
            // place in the grammar: `'a' LIKE 'a' + 0` is a syntax error.
            let pattern = self.parse_expr(prec::UNARY)?;
            let escape = self.parse_opt_escape_clause()?;
            Ok(Expr::Like {
                expr: Box::new(left),
                pattern: Box::new(pattern),
                not,
                ilike,
                escape,
            })
        } else if self.is_kw(kw::REGEXP) || self.is_kw(kw::RLIKE) {
            self.advance();
            // Same `SimpleExpr` pattern precedence as `LIKE` above:
            // `pkg/parser/expr_parser.go`'s `parseRegexpExpr` is
            // `parseExpression(precUnary)` under the note "yacc: BitExpr
            // RegexpOrNotOp SimpleExpr — pattern is SimpleExpr".
            let pattern = self.parse_expr(prec::UNARY)?;
            Ok(Expr::Regexp {
                expr: Box::new(left),
                pattern: Box::new(pattern),
                not,
            })
        } else if self.is_kw(kw::BETWEEN) {
            self.advance();
            let low = self.parse_expr(prec::PREDICATE + 1)?;
            self.expect_kw(kw::AND)?;
            let high = self.parse_expr(prec::PREDICATE)?;
            Ok(Expr::Between {
                expr: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
                not,
            })
        } else {
            Err(self.err_here("expected IN / LIKE / REGEXP / BETWEEN after NOT"))
        }
    }

    /// Parses an OPTIONAL `ESCAPE 'char'` clause following `LIKE`'s own
    /// pattern operand — read directly from real TiDB's own
    /// `parseLikeExpr` (`pkg/parser/expr_parser.go`): the escape
    /// argument is a MANDATORY string literal of BYTE length 0 or 1
    /// (any other length is a genuine `ParseError`,
    /// `ErrWrongArguments`). A written clause is always `Some`, even
    /// `ESCAPE '\'`: Go keeps `EscapeExplicit`, which decides whether
    /// NO_BACKSLASH_ESCAPES may drop the escape.
    fn parse_opt_escape_clause(&mut self) -> PResult<Option<u8>> {
        if !self.is_kw(kw::ESCAPE) {
            return Ok(None);
        }
        self.advance();
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here("expected a string literal after ESCAPE"));
        }
        let decoded = self.bumped_string();
        match decoded.as_bytes() {
            [] => Ok(Some(0)),
            [b] => Ok(Some(*b)),
            _ => Err(self.err_coded(
                &crate::parser_errors::ERR_WRONG_ARGUMENTS,
                "Incorrect arguments to ESCAPE",
            )),
        }
    }

    /// Go `parseIsExpr` (`expr_parser.go:702`): the second result is Go's
    /// `chainable` — `IS [NOT] NULL` chains at boolean_primary level
    /// (`true`), while `IS [NOT] TRUE/FALSE/UNKNOWN` sit at expression level
    /// and do NOT chain (`false`, including UNKNOWN despite its Null node).
    pub(crate) fn parse_is_expr(&mut self, left: Expr) -> PResult<(Expr, bool)> {
        self.expect_kw(kw::IS)?;
        let not = self.is_kw(kw::NOT);
        if not {
            self.advance();
        }
        let (target, chainable) = if self.is_kw(kw::NULL) {
            self.advance();
            (IsTarget::Null, true)
        } else if self.is_kw(kw::TRUE) {
            self.advance();
            (IsTarget::True, false)
        } else if self.is_kw(kw::FALSE) {
            self.advance();
            (IsTarget::False, false)
        } else if self.is_kw(kw::UNKNOWN) {
            // `IS [NOT] UNKNOWN` is the same node as `IS [NOT] NULL` in the Go
            // AST (IsNullExpr), and restores as NULL — but it still does not
            // chain (Go `expr_parser.go:738`).
            self.advance();
            (IsTarget::Null, false)
        } else {
            return Err(self.err_here("expected NULL / TRUE / FALSE / UNKNOWN after IS"));
        };
        Ok((
            Expr::Is {
                expr: Box::new(left),
                target,
                not,
            },
            chainable,
        ))
    }
}

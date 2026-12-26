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

//! Aggregates and window functions: `parse_aggregate` (which detects a
//! trailing `OVER` and dispatches to `Expr::Window`), the ranking/value/
//! distribution window families, the `OVER (...)` clause and its explicit
//! `ROWS`/`RANGE` frames, and `GROUP_CONCAT`.
//!
//! This mirrors Go's `SumExpr` and `WindowFuncCall` production families in
//! `pkg/parser/parser.y`.

use super::*;
use tidb_lexer::kw;

impl<'sql> Parser<'sql> {
    /// Go `SumExpr` but `GROUP_CONCAT`. `COUNT(*)` is `COUNT(1)`, as in Go.
    /// `OVER` makes it a window function.
    pub(super) fn parse_aggregate(&mut self) -> PResult<Expr> {
        let keyword = self.peek().keyword;
        let written = self.bump().text;
        let name = aggregate_name(keyword);
        self.expect_op("(")?;
        let mut distinct = false;
        let mut windowing = true;
        let args = match keyword {
            kw::APPROX_COUNT_DISTINCT | kw::APPROX_PERCENTILE => {
                windowing = false;
                self.parse_expr_list()?
            }
            kw::COUNT if self.is_op("*") => {
                self.advance();
                vec![Expr::Int("1".into())]
            }
            kw::COUNT if self.eat_distinct() => {
                distinct = true;
                windowing = false;
                self.parse_expr_list()?
            }
            kw::JSON_OBJECTAGG => {
                let key = self.parse_all_expr()?;
                self.expect_op(",")?;
                vec![key, self.parse_all_expr()?]
            }
            kw::COUNT
            | kw::BIT_AND
            | kw::BIT_OR
            | kw::BIT_XOR
            | kw::MAX_COUNT
            | kw::MIN_COUNT
            | kw::JSON_ARRAYAGG => vec![self.parse_all_expr()?],
            _ => {
                distinct = self.eat_distinct();
                vec![self.parse_all_expr()?]
            }
        };
        self.expect_op(")")?;
        let written = function_name_as_written(&written);
        if windowing && self.is_kw(kw::OVER) {
            return Ok(Expr::Window {
                name: written,
                args,
                distinct,
                ignore_nulls: false,
                from_last: false,
                over: self.parse_windowing_clause()?,
            });
        }
        Ok(Expr::Aggregate {
            name: tidb_ast::Name::new_static(name),
            written: Some(written),
            distinct,
            args,
        })
    }

    /// `DistinctKwd`, if it is next.
    fn eat_distinct(&mut self) -> bool {
        let distinct = self.is_kw(kw::DISTINCT) || self.is_kw(kw::DISTINCTROW);
        if distinct {
            self.advance();
        }
        distinct
    }

    /// `["ALL"] Expression`.
    fn parse_all_expr(&mut self) -> PResult<Expr> {
        if self.is_kw(kw::ALL) {
            self.advance();
        }
        self.parse_expr(prec::NONE)
    }

    /// Go `WindowFuncCall`: the functions that are nothing but window
    /// functions.
    pub(super) fn parse_window_func(&mut self) -> PResult<Expr> {
        let keyword = self.peek().keyword;
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let args = match keyword {
            kw::NTILE => vec![self.parse_expr(prec::UNARY)?],
            kw::FIRST_VALUE | kw::LAST_VALUE => vec![self.parse_expr(prec::NONE)?],
            kw::NTH_VALUE => {
                let value = self.parse_expr(prec::NONE)?;
                self.expect_op(",")?;
                vec![value, self.parse_expr(prec::UNARY)?]
            }
            kw::LEAD | kw::LAG => {
                let mut args = vec![self.parse_expr(prec::NONE)?];
                if self.is_op(",") {
                    self.advance();
                    args.push(self.parse_num_literal_or_marker()?);
                    if self.is_op(",") {
                        self.advance();
                        args.push(self.parse_expr(prec::NONE)?);
                    }
                }
                args
            }
            _ => Vec::new(),
        };
        self.expect_op(")")?;
        let mut from_last = false;
        if keyword == kw::NTH_VALUE && self.is_kw(kw::FROM) {
            self.advance();
            from_last = self.is_kw(kw::LAST);
            if !from_last && !self.is_kw(kw::FIRST) {
                return Err(self.err_here("expected FIRST or LAST"));
            }
            self.advance();
        }
        let ignore_nulls = self.is_kw(kw::IGNORE);
        let null_treatment = matches!(
            keyword,
            kw::LEAD | kw::LAG | kw::FIRST_VALUE | kw::LAST_VALUE | kw::NTH_VALUE
        );
        if null_treatment && (ignore_nulls || self.is_kw(kw::RESPECT)) {
            self.advance();
            self.expect_kw(kw::NULLS)?;
        }
        Ok(Expr::Window {
            name,
            args,
            distinct: false,
            ignore_nulls,
            from_last,
            over: self.parse_windowing_clause()?,
        })
    }

    /// `NumLiteral` or `paramMarker`.
    fn parse_num_literal_or_marker(&mut self) -> PResult<Expr> {
        let token = self.peek();
        if matches!(token.kind, TokenKind::IntLit | TokenKind::FloatLit | TokenKind::DecLit)
            || (token.kind == TokenKind::Op && token.text == "?")
        {
            return self.parse_prefix(prec::UNARY);
        }
        Err(self.err_here("expected a number"))
    }

    /// `WindowingClause`: `"OVER" WindowNameOrSpec`. The two forms restore
    /// differently, see [`WindowOver`].
    fn parse_windowing_clause(&mut self) -> PResult<WindowOver> {
        self.expect_kw(kw::OVER)?;
        if self.is_op("(") {
            Ok(WindowOver::Def(Box::new(self.parse_window_def_body()?)))
        } else {
            let name = self.parse_identifier_name()?;
            // An empty name names no window: `()`.
            if name.is_empty() {
                return Ok(WindowOver::Def(Box::default()));
            }
            Ok(WindowOver::Name(name))
        }
    }

    /// Parses a window definition's own body, INCLUDING its enclosing
    /// parentheses: `(PARTITION BY expr, ... ORDER BY expr [ASC|DESC],
    /// ... [ROWS ...])`, with an OPTIONAL leading base-window name before
    /// any of those clauses — shared by a parenthesized `OVER (...)`
    /// reference and one entry of a top-level `WINDOW name AS (...)`
    /// clause alike (`crate::select::Parser::parse_window_clause`). A
    /// leading identifier is read as the base name whenever the CURRENT
    /// token isn't already `PARTITION`/`ORDER`/`ROWS`/`RANGE`/`)` — those
    /// are all keywords or an operator, never a plain `Ident`, so no
    /// separate lookahead check is needed to tell them apart. What an
    /// extension's own `spec` may add on top of a named `base` (never
    /// `PARTITION BY`; `ORDER BY`/a frame only if the base doesn't
    /// already have one) is a real MySQL/TiDB restriction (confirmed via
    /// `gorun`) but NOT a parse-time one — the grammar accepts any
    /// combination syntactically here, validated only when
    /// `tidb_exec::window` resolves a window function's `OVER` clause.
    /// `RANGE BETWEEN ...` parses via the exact same [`Parser::parse_window_frame`]
    /// as `ROWS`, just tagged [`FrameKind::Range`] — validating that a
    /// numeric offset bound needs EXACTLY one `ORDER BY` column, and the
    /// DESC-aware sign flip on that offset, both happen only when
    /// `tidb_exec::window` resolves a window function's `OVER` clause
    /// (see [`WindowFrame`]'s own doc), not here.
    pub(crate) fn parse_window_def_body(&mut self) -> PResult<WindowDef> {
        self.expect_op("(")?;
        let base = if crate::is_identifier(self.peek()) {
            Some(self.parse_identifier()?).filter(|name| !name.is_empty())
        } else {
            None
        };
        let mut partition_by = Vec::new();
        if self.is_kw(kw::PARTITION) {
            self.advance();
            self.expect_kw(kw::BY)?;
            partition_by = self.parse_order_list()?;
        }
        let mut order_by = Vec::new();
        if self.is_kw(kw::ORDER) {
            self.advance();
            self.expect_kw(kw::BY)?;
            order_by = self.parse_order_list()?;
        }
        let frame = if self.is_kw(kw::ROWS) {
            self.advance();
            Some(self.parse_window_frame(FrameKind::Rows)?)
        } else if self.is_kw(kw::RANGE) {
            self.advance();
            Some(self.parse_window_frame(FrameKind::Range)?)
        } else if self.is_kw(kw::GROUPS) {
            self.advance();
            Some(self.parse_window_frame(FrameKind::Groups)?)
        } else {
            None
        };
        self.expect_op(")")?;
        Ok(WindowDef {
            base,
            spec: WindowSpec {
                partition_by,
                order_by,
                frame,
            },
        })
    }

    /// Parses the body of a `ROWS`/`RANGE` frame clause AFTER the
    /// `ROWS`/`RANGE` keyword itself (`kind` says which): either `BETWEEN
    /// <bound> AND <bound>`, or the single-bound shorthand `<bound>`
    /// alone, normalized to `BETWEEN <bound> AND CURRENT ROW` (matching
    /// real TiDB's own restore — confirmed via `godump`, there is only
    /// one shape past this point, for EITHER kind).
    fn parse_window_frame(&mut self, kind: FrameKind) -> PResult<WindowFrame> {
        if self.is_kw(kw::BETWEEN) {
            self.advance();
            let start = self.parse_frame_bound(true)?;
            self.expect_kw(kw::AND)?;
            let end = self.parse_frame_bound(true)?;
            Ok(WindowFrame { kind, start, end })
        } else {
            let start = self.parse_frame_bound(false)?;
            Ok(WindowFrame {
                kind,
                start,
                end: FrameBound::CurrentRow,
            })
        }
    }

    /// `WindowFrameBound`, or `WindowFrameStart`, which has no `FOLLOWING`.
    fn parse_frame_bound(&mut self, following: bool) -> PResult<FrameBound> {
        if self.is_kw(kw::CURRENT) {
            self.advance();
            self.expect_kw(kw::ROW)?;
            return Ok(FrameBound::CurrentRow);
        }
        let offset = if self.is_kw(kw::UNBOUNDED) {
            self.advance();
            None
        } else if self.is_kw(kw::INTERVAL) {
            Some(Box::new(self.parse_interval_value()?))
        } else {
            Some(Box::new(self.parse_num_literal_or_marker()?))
        };
        let follows = following && self.is_kw(kw::FOLLOWING);
        if follows {
            self.advance();
        } else {
            self.expect_kw(kw::PRECEDING)?;
        }
        Ok(match (offset, follows) {
            (None, false) => FrameBound::UnboundedPreceding,
            (None, true) => FrameBound::UnboundedFollowing,
            (Some(offset), false) => FrameBound::Preceding(offset),
            (Some(offset), true) => FrameBound::Following(offset),
        })
    }

    /// Parses `GROUP_CONCAT([DISTINCT] expr [, expr ...] [SEPARATOR 'str'])`,
    /// with an optional trailing `OVER (...)`. Go's grammar accepts
    /// `GROUP_CONCAT(...) OVER (...)` unconditionally at parse time (any
    /// aggregate name may take an `OVER` suffix — `pkg/parser`'s
    /// `parseFuncCall`) and rejects it later at plan time with 1235 `This
    /// version of TiDB doesn't yet support 'group_concat as window
    /// function'` (see `tidb_exec::window`'s `build_call`, which raises the
    /// same 1235 by name). So this parses the `OVER` clause too rather than
    /// erroring on the stray token, and returns `Expr::Window` instead of
    /// `Expr::GroupConcat` — the `ORDER BY`/`SEPARATOR` already consumed
    /// above that clause are then dropped, mirroring Go's
    /// `parseWindowFuncExpr`, which copies only `Args`/`Distinct` from the
    /// aggregate node into the window node, never `Order`.
    pub(crate) fn parse_group_concat(&mut self) -> PResult<Expr> {
        let written = self.bump().text.clone(); // GROUP_CONCAT
        self.expect_op("(")?;
        let distinct = self.eat_distinct();
        if self.is_kw(kw::ALL) {
            self.advance();
        }
        let mut args = self.parse_expr_list()?;
        // `ORDER BY` controls the row order within the concatenated
        // result — reuses the SAME item grammar (including positional
        // references) the outer `SELECT`'s own `ORDER BY` does, via the
        // same `parse_order_list`, confirmed via `godump restore`:
        // `GROUP_CONCAT(a, b ORDER BY 1 DESC, a)`.
        let order_by = if self.is_kw(kw::ORDER) {
            self.advance();
            self.expect_kw(kw::BY)?;
            self.parse_order_list()?
        } else {
            Vec::new()
        };
        let separator = if self.is_kw(kw::SEPARATOR) {
            self.advance();
            let t = self.peek().clone();
            if t.kind != TokenKind::Str {
                return Err(self.err_here("expected a string literal after SEPARATOR"));
            }
            self.advance();
            tidb_ast::Name::from(self.decode_string(&t.text))
        } else {
            tidb_ast::Name::new_inline(",")
        };
        self.expect_op(")")?;
        if self.is_kw(kw::OVER) {
            let over = self.parse_windowing_clause()?;
            // Go keeps the separator, the last argument of the aggregate, and
            // drops the order.
            args.push(Expr::String(separator.to_string().into()));
            return Ok(Expr::Window {
                name: "GROUP_CONCAT".into(),
                args,
                distinct,
                ignore_nulls: false,
                from_last: false,
                over,
            });
        }
        Ok(Expr::GroupConcat {
            written: Some(tidb_ast::Name::new(&*written)),
            distinct,
            args,
            order_by,
            separator: Box::new(tidb_ast::TypedString::new(
                separator,
                self.connection_charset,
                self.connection_collation,
            )),
        })
    }
}

/// The name of Go's `AggregateFuncExpr.F` and `WindowFuncExpr.Name`: as
/// written, but `ast.AggFuncStddevPop` / `ast.AggFuncVarPop` for every
/// spelling of those two. It is observable: `NewWindowFuncDesc` matches its
/// NOT NULL fixups against it case-sensitively, and errors quote it.
fn function_name_as_written(written: &str) -> tidb_ast::Name {
    match crate::ascii_lower(&written).as_bytes() {
        b"std" | b"stddev" | b"stddev_pop" => tidb_ast::Name::new_static("stddev_pop"),
        b"variance" | b"var_pop" => tidb_ast::Name::new_static("var_pop"),
        _ => tidb_ast::Name::new(written),
    }
}

/// The name Go's `AggregateFuncExpr` gives the aggregate function `keyword`.
fn aggregate_name(keyword: tidb_lexer::KeywordId) -> &'static str {
    match keyword {
        kw::STD | kw::STDDEV | kw::STDDEV_POP => "STDDEV_POP",
        kw::VARIANCE | kw::VAR_POP => "VAR_POP",
        _ => keyword.upper(),
    }
}

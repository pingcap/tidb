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

//! Expressions that start with a keyword: Go `parser.y`'s
//! `FunctionCallKeyword`, `FunctionCallNonKeyword` and `SumExpr`, and the
//! keyword-led forms of `SimpleExpr`.

use super::*;
use tidb_lexer::{kw, KeywordId};

impl<'sql> Parser<'sql> {
    /// A function with its own grammar, its name directly before the `(`
    /// ([`TokenKind::BuiltinFunc`]).
    pub(super) fn parse_builtin_func(&mut self) -> PResult<Expr> {
        match self.peek().keyword {
            kw::CAST => self.parse_cast(),
            kw::CURDATE => self.parse_optional_braces_func(),
            kw::CURTIME | kw::SYSDATE => self.parse_datetime_precision_func(),
            kw::DATE_ADD | kw::DATE_SUB => self.parse_date_arith(),
            kw::EXTRACT => self.parse_extract(),
            kw::FTS_MATCH_WORD | kw::NOW => self.parse_named_func(),
            kw::GROUP_CONCAT => self.parse_group_concat(),
            kw::MID | kw::SUBSTR | kw::SUBSTRING => self.parse_substring_func(),
            kw::POSITION => self.parse_position_func(),
            kw::TRANSLATE => self.parse_translate(),
            kw::TRIM => self.parse_trim(),
            _ => self.parse_aggregate(),
        }
    }

    /// An expression whose first token is a keyword. A keyword with no grammar
    /// of its own here is an identifier, unless it is reserved.
    pub(super) fn parse_keyword_expr(&mut self, min_prec: u8) -> PResult<Expr> {
        let keyword = self.peek().keyword;
        let called = self.is_op_at(1, "(");
        match keyword {
            kw::NULL => {
                self.advance();
                Ok(Expr::Null)
            }
            kw::TRUE => {
                self.advance();
                Ok(Expr::Bool(true))
            }
            kw::FALSE => {
                self.advance();
                Ok(Expr::Bool(false))
            }
            kw::NOT => self.parse_not(min_prec),
            kw::EXISTS => {
                self.advance();
                Ok(Expr::Exists {
                    subquery: self.parse_query_subquery()?,
                    not: false,
                })
            }
            kw::CASE => self.parse_case(),
            kw::BINARY => self.parse_binary_operator(),
            kw::CONVERT => self.parse_convert(),
            kw::ROW => self.parse_row_constructor(),
            kw::DEFAULT => self.parse_default_expr(),
            kw::VALUES => self.parse_values_func(),
            kw::MATCH if min_prec <= prec::NOT => self.parse_match_against(),
            kw::CURRENT_DATE | kw::CURRENT_ROLE | kw::CURRENT_USER | kw::UTC_DATE | kw::TIDB_CURRENT_TSO => {
                self.parse_optional_braces_func()
            }
            kw::CURRENT_TIME
            | kw::CURRENT_TIMESTAMP
            | kw::LOCALTIME
            | kw::LOCALTIMESTAMP
            | kw::UTC_TIME
            | kw::UTC_TIMESTAMP => self.parse_datetime_precision_func(),
            kw::CHAR => self.parse_char_func(),
            kw::MOD => self.parse_mod_func(),
            kw::INSERT => self.parse_insert_func(),
            kw::ROW_NUMBER
            | kw::RANK
            | kw::DENSE_RANK
            | kw::PERCENT_RANK
            | kw::CUME_DIST
            | kw::NTILE
            | kw::LEAD
            | kw::LAG
            | kw::FIRST_VALUE
            | kw::LAST_VALUE
            | kw::NTH_VALUE => self.parse_window_func(),
            kw::DATE if self.peek_n(1).kind == TokenKind::Str => {
                self.parse_typed_literal(CastStyle::DateLiteral, CastType::Date)
            }
            kw::TIME if self.peek_n(1).kind == TokenKind::Str => {
                self.parse_typed_literal(CastStyle::TimeLiteral, CastType::Time { fsp: None })
            }
            kw::TIMESTAMP if self.peek_n(1).kind == TokenKind::Str => {
                self.parse_typed_literal(CastStyle::TimestampLiteral, CastType::DateTime { fsp: None })
            }
            kw::NEXT if self.is_kw_at(1, kw::VALUE) => self.parse_next_value_for(),
            kw::AVG | kw::JSON_ARRAYAGG | kw::JSON_OBJECTAGG if called => self.parse_aggregate(),
            kw::JSON_SUM_CRC32 if called => self.parse_json_sum_crc32(),
            kw::ADDDATE | kw::SUBDATE if called => self.parse_adddate_or_subdate(),
            kw::GET_FORMAT if called => self.parse_get_format(),
            kw::TIMESTAMPADD if called => self.parse_timestamp_add(),
            kw::TIMESTAMPDIFF if called => self.parse_timestamp_diff(),
            kw::WEIGHT_STRING if called => self.parse_weight_string(),
            kw::LASTVAL | kw::NEXTVAL | kw::SETVAL if called => self.parse_sequence_func(),
            kw::COMPRESS | kw::PASSWORD if called => self.parse_named_func(),
            _ if called && is_function_name_conflict(keyword) => self.parse_named_func(),
            _ if crate::is_identifier(self.peek()) => self.parse_ident_or_func(),
            _ => {
                let named = usize::from(is_function_name_conflict(keyword));
                Err(self.err_at(named, "reserved keyword in expression"))
            }
        }
    }

    /// `NOT Expression`; under `HIGH_NOT_PRECEDENCE`, `NOT SimpleExpr`.
    fn parse_not(&mut self, min_prec: u8) -> PResult<Expr> {
        let (precedence, op) = if self.high_not_precedence {
            (prec::UNARY, UnaryOp::Not)
        } else {
            (prec::NOT, UnaryOp::NotKeyword)
        };
        if min_prec > precedence {
            return Err(self.err_here("NOT not allowed at this precedence"));
        }
        self.advance();
        Ok(match self.parse_expression(precedence)? {
            // `NOT EXISTS (...)` restores as written.
            Expr::Exists { subquery, not } => Expr::Exists { subquery, not: !not },
            operand => Expr::Unary(op, Box::new(operand)),
        })
    }

    /// `'(' ExpressionListOpt ')'`.
    pub(super) fn parse_call_args(&mut self) -> PResult<Vec<Expr>> {
        self.expect_op("(")?;
        let args = if self.is_op(")") { Vec::new() } else { self.parse_expr_list()? };
        self.expect_op(")")?;
        Ok(args)
    }

    /// `name '(' ExpressionListOpt ')'`, the name being the current token.
    pub(crate) fn parse_named_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        Ok(Expr::Func {
            name,
            args: self.parse_call_args()?,
            origin_position,
        })
    }

    /// `FunctionNameOptionalBraces OptionalBraces`, and `CURDATE '(' ')'`.
    fn parse_optional_braces_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        if self.is_op("(") {
            self.advance();
            self.expect_op(")")?;
        }
        Ok(Expr::Func {
            name,
            args: Vec::new(),
            origin_position,
        })
    }

    /// `FunctionNameDatetimePrecision FuncDatetimePrec`, `CURTIME` and
    /// `SYSDATE`: the precision is an integer literal, not an expression.
    pub(crate) fn parse_datetime_precision_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        let args = self.parse_precision_args(true)?;
        Ok(Expr::Func {
            name,
            args,
            origin_position,
        })
    }

    /// The optional `([precision])` of a time function.
    pub(crate) fn parse_precision_args(&mut self, accepts_precision: bool) -> PResult<Vec<Expr>> {
        let mut args = Vec::new();
        if self.is_op("(") {
            self.advance();
            if accepts_precision && self.peek().kind == TokenKind::IntLit {
                args.push(Expr::Int(tidb_ast::Name::new(&*self.bump().text)));
            }
            self.expect_op(")")?;
        }
        Ok(args)
    }

    /// `VALUES '(' SimpleIdent ')'`.
    fn parse_values_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let column = self.parse_simple_ident()?;
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args: vec![Expr::Column(column)],
            origin_position,
        })
    }

    /// `MOD(a, b)` is Go's `a % b`, not a function call.
    fn parse_mod_func(&mut self) -> PResult<Expr> {
        self.advance(); // MOD
        self.expect_op("(")?;
        let left = self.parse_expression(prec::NONE)?;
        self.expect_op(",")?;
        let right = self.parse_expression(prec::NONE)?;
        self.expect_op(")")?;
        Ok(Expr::Binary(BinaryOp::Mod, Box::new(left), Box::new(right)))
    }

    /// The string function `INSERT(...)`, which Go names `insert_func`.
    fn parse_insert_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        self.advance(); // INSERT
        Ok(Expr::Func {
            name: "INSERT_FUNC".into(),
            args: self.parse_call_args()?,
            origin_position,
        })
    }

    /// `TRANSLATE '(' Expression ',' Expression ',' Expression ')'`.
    fn parse_translate(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let mut args = vec![self.parse_expression(prec::NONE)?];
        for _ in 0..2 {
            self.expect_op(",")?;
            args.push(self.parse_expression(prec::NONE)?);
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args,
            origin_position,
        })
    }

    /// `LASTVAL '(' TableName ')'`, `NEXTVAL '(' TableName ')'` and
    /// `SETVAL '(' TableName ',' SignedNum ')'`.
    fn parse_sequence_func(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        let sets = self.is_kw(kw::SETVAL);
        let name = tidb_ast::Name::new(&*self.bump().text);
        self.expect_op("(")?;
        let mut args = vec![Expr::TableName(self.parse_table_name()?)];
        if sets {
            self.expect_op(",")?;
            let number = self.parse_signed_num()?;
            let value = Expr::Int(tidb_ast::Name::new(number.unsigned_abs().to_string()));
            args.push(if number < 0 {
                Expr::Unary(UnaryOp::Minus, Box::new(value))
            } else {
                value
            });
        }
        self.expect_op(")")?;
        Ok(Expr::Func {
            name,
            args,
            origin_position,
        })
    }

    /// `NEXT VALUE FOR TableName`, which is `NEXTVAL(TableName)`.
    fn parse_next_value_for(&mut self) -> PResult<Expr> {
        let origin_position = self.peek().offset;
        self.advance(); // NEXT
        self.advance(); // VALUE
        self.expect_kw(kw::FOR)?;
        Ok(Expr::Func {
            name: "NEXTVAL".into(),
            args: vec![Expr::TableName(self.parse_table_name()?)],
            origin_position,
        })
    }

}

/// Go `FunctionNameConflict`: the keywords that name an ordinary function.
fn is_function_name_conflict(keyword: KeywordId) -> bool {
    matches!(
        keyword,
        kw::ASCII
            | kw::CHARSET
            | kw::COALESCE
            | kw::COLLATION
            | kw::DATE
            | kw::DATABASE
            | kw::SCHEMA
            | kw::DAY
            | kw::GEOMCOLLECTION
            | kw::GEOMETRYCOLLECTION
            | kw::HOUR
            | kw::IF
            | kw::LOG
            | kw::FORMAT
            | kw::LEFT
            | kw::LINESTRING
            | kw::MICROSECOND
            | kw::MINUTE
            | kw::MONTH
            | kw::MULTILINESTRING
            | kw::MULTIPOINT
            | kw::MULTIPOLYGON
            | kw::POINT
            | kw::POLYGON
            | kw::QUARTER
            | kw::REPEAT
            | kw::REPLACE
            | kw::REVERSE
            | kw::RIGHT
            | kw::ROW_COUNT
            | kw::SECOND
            | kw::TIME
            | kw::TIMESTAMP
            | kw::TRUNCATE
            | kw::USER
            | kw::UUID
            | kw::WEEK
            | kw::YEAR
            | kw::STANDARD
            | kw::MULTILINGUAL
            | kw::NGRAM
            | kw::EXACT
            | kw::PATH_HIERARCHY
            | kw::MIN_GRAM
            | kw::MAX_GRAM
            | kw::LOWER_CASE
            | kw::GRANULARITY
            | kw::DELIMITER
    )
}

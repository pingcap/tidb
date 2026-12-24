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

//! Go's `ADMIN ALTER DDL JOBS` parser leaf.

use tidb_ast::{AdminAlterDdlJobOption, AdminAlterDdlJobsStmt, Expr, UnaryOp};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

/// Parses the source-owned `ADMIN ALTER DDL JOBS` branch.
pub(super) fn parse(parser: &mut Parser) -> PResult<Option<AdminAlterDdlJobsStmt>> {
    if !parser.is_kw_at(1, kw::ALTER) || !parser.is_kw_at(2, kw::DDL) {
        return Ok(None);
    }

    parser.expect_kw(kw::ADMIN)?;
    parser.expect_kw(kw::ALTER)?;
    parser.expect_kw(kw::DDL)?;
    // Go consumes the noun token without checking it and restores JOBS.
    parser.bump();

    // The source likewise parses the following token with strconv and
    // discards the error, leaving zero for EOF or non-numeric tokens.
    let job_number = parser.bump().text.parse().unwrap_or_default();

    let mut options = Vec::new();
    while parser.peek().kind != TokenKind::Eof && !parser.is_op(";") {
        let option_token = parser.peek().clone();
        parser.bump();
        if parser.is_op("=") || parser.is_op(":=") {
            parser.bump();
        } else {
            return Err(parser.err_here("expected '=' or ':=' after ADMIN ALTER DDL JOBS option"));
        }
        let value = parse_signed_literal(parser)?;
        options.push(AdminAlterDdlJobOption {
            name: tidb_mysql::to_lowercase(&parser.table_name_token_text(option_token)),
            value,
        });
        if parser.is_op(",") {
            parser.bump();
        } else {
            break;
        }
    }

    // Go `parser.y`'s `AlterJobOptionList` holds at least one option.
    if options.is_empty() {
        return Err(parser.err_here("expected an ADMIN ALTER DDL JOBS option"));
    }
    Ok(Some(AdminAlterDdlJobsStmt {
        job_number,
        options,
    }))
}

/// Go's `SignedLiteral`: one scalar literal, or `+`/`-` directly followed by
/// a numeric literal. This is intentionally literal-only; option expressions
/// are validated by the DDL job subsystem rather than generalized here.
fn parse_signed_literal(parser: &mut Parser) -> PResult<Expr> {
    if parser.is_op("+") || parser.is_op("-") {
        let operator = if parser.is_op("+") {
            UnaryOp::Plus
        } else {
            UnaryOp::Minus
        };
        parser.bump();
        if !matches!(
            parser.peek().kind,
            TokenKind::IntLit | TokenKind::FloatLit | TokenKind::DecLit
        ) {
            return Err(parser.err_here("expected numeric ADMIN ALTER DDL JOBS literal"));
        }
        return Ok(Expr::Unary(
            operator,
            Box::new(parser.parse_expr(prec::UNARY)?),
        ));
    }
    if !matches!(
        parser.peek().kind,
        TokenKind::IntLit
            | TokenKind::FloatLit
            | TokenKind::DecLit
            | TokenKind::Str
            | TokenKind::CharsetIntroducer
            | TokenKind::HexLit
            | TokenKind::BitLit
    ) && !(parser.is_kw(kw::NULL) || parser.is_kw(kw::TRUE) || parser.is_kw(kw::FALSE))
    {
        return Err(parser.err_here("expected ADMIN ALTER DDL JOBS literal"));
    }
    parser.parse_expr(prec::UNARY)
}

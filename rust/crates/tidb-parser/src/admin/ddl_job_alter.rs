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

use tidb_ast::{AdminAlterDdlJobOption, AdminAlterDdlJobsStmt};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::ddl::alter::parse_signed_literal;
use crate::{PResult, Parser};

/// Parses `ADMIN ALTER DDL JOBS job option = literal, ...`.
pub(super) fn parse(parser: &mut Parser) -> PResult<Option<AdminAlterDdlJobsStmt>> {
    if !parser.is_kw_at(1, kw::ALTER)
        || !parser.is_kw_at(2, kw::DDL)
        || !parser.is_kw_at(3, kw::JOBS)
    {
        return Ok(None);
    }
    for _ in 0..4 {
        parser.bump();
    }
    let job_number = parser.parse_int64_num()?;
    let mut options = Vec::new();
    loop {
        if parser.peek().kind != TokenKind::Ident {
            return Err(parser.err_here("expected an ADMIN ALTER DDL JOBS option"));
        }
        let name = parser.parse_identifier()?;
        parser.expect_op("=")?;
        options.push(AdminAlterDdlJobOption {
            name: tidb_mysql::to_lowercase(&name),
            value: parse_signed_literal(parser)?,
        });
        if !parser.is_op(",") {
            break;
        }
        parser.bump();
    }
    Ok(Some(AdminAlterDdlJobsStmt {
        job_number,
        options,
    }))
}

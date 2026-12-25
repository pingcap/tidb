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

//! Go's shared `ADMIN {CANCEL|PAUSE|RESUME} DDL JOBS` parser leaf.

use tidb_ast::{AdminDdlJobControlKind, AdminDdlJobControlStmt};
use tidb_lexer::kw;

use crate::{PResult, Parser};

pub(super) fn parse(parser: &mut Parser) -> PResult<Option<AdminDdlJobControlStmt>> {
    let kind = if parser.is_kw_at(1, kw::CANCEL) {
        AdminDdlJobControlKind::Cancel
    } else if parser.is_kw_at(1, kw::PAUSE) {
        AdminDdlJobControlKind::Pause
    } else if parser.is_kw_at(1, kw::RESUME) {
        AdminDdlJobControlKind::Resume
    } else {
        return Ok(None);
    };

    if !parser.is_kw_at(2, kw::DDL) || !parser.is_kw_at(3, kw::JOBS) {
        return Ok(None);
    }
    for _ in 0..4 {
        parser.bump();
    }

    let job_ids = parser.parse_num_list()?;
    Ok(Some(AdminDdlJobControlStmt { kind, job_ids }))
}

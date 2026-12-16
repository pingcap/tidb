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

//! Complete standalone `FLUSH` grammar from `pkg/parser/misc_stmt_parser.go`.

use tidb_ast::{FlushLogType, FlushStmt, FlushStmtType};
use tidb_lexer::kw;

use crate::{is_ident_like_name, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_flush(&mut self) -> PResult<FlushStmt> {
        self.expect_kw(kw::FLUSH)?;
        let no_write_to_binlog = if self.is_kw(kw::NO_WRITE_TO_BINLOG) || self.is_kw(kw::LOCAL) {
            self.advance();
            true
        } else {
            false
        };

        let target = if self.is_kw(kw::STATUS) {
            self.advance();
            FlushStmtType::Status
        } else if self.is_kw(kw::PRIVILEGES) {
            self.advance();
            FlushStmtType::Privileges
        } else if self.is_kw(kw::STATS_DELTA) {
            self.advance();
            let objects = self.parse_stats_object_list()?;
            let cluster = if self.is_kw(kw::CLUSTER) {
                self.advance();
                true
            } else {
                false
            };
            FlushStmtType::StatsDelta { objects, cluster }
        } else if self.is_kw(kw::TABLE) || self.is_kw(kw::TABLES) {
            self.advance();
            let mut tables = Vec::new();
            if !self.is_kw(kw::WITH) && is_ident_like_name(self.peek()) {
                tables.push(self.parse_ident_like_name_path()?);
                while self.is_op(",") {
                    self.advance();
                    tables.push(self.parse_ident_like_name_path()?);
                }
            }
            let read_lock = if self.is_kw(kw::WITH) {
                self.advance();
                self.expect_kw(kw::READ)?;
                self.expect_kw(kw::LOCK)?;
                true
            } else {
                false
            };
            FlushStmtType::Tables { tables, read_lock }
        } else if self.is_kw(kw::TIDB) {
            self.advance();
            self.expect_kw(kw::PLUGINS)?;
            let mut plugins = Vec::new();
            if is_ident_like_name(self.peek()) {
                plugins.push(self.parse_ident_like_name()?);
                while self.is_op(",") {
                    self.advance();
                    plugins.push(self.parse_ident_like_name()?);
                }
            }
            FlushStmtType::TiDbPlugins(plugins)
        } else if self.is_kw(kw::HOSTS) {
            self.advance();
            FlushStmtType::Hosts
        } else if self.is_kw(kw::CLIENT_ERRORS_SUMMARY) {
            self.advance();
            FlushStmtType::ClientErrorsSummary
        } else {
            let log_type = if self.is_kw(kw::LOGS) {
                self.advance();
                Some(FlushLogType::Default)
            } else if self.is_kw(kw::BINARY) {
                self.advance();
                self.expect_kw(kw::LOGS)?;
                Some(FlushLogType::Binary)
            } else if self.is_kw(kw::ENGINE) {
                self.advance();
                self.expect_kw(kw::LOGS)?;
                Some(FlushLogType::Engine)
            } else if self.is_kw(kw::ERROR) {
                self.advance();
                self.expect_kw(kw::LOGS)?;
                Some(FlushLogType::Error)
            } else if self.is_kw(kw::GENERAL) {
                self.advance();
                self.expect_kw(kw::LOGS)?;
                Some(FlushLogType::General)
            } else if self.is_kw(kw::SLOW) {
                self.advance();
                self.expect_kw(kw::LOGS)?;
                Some(FlushLogType::Slow)
            } else {
                None
            };
            FlushStmtType::Logs(log_type.ok_or_else(|| self.err_here("unsupported FLUSH target"))?)
        };
        Ok(FlushStmt {
            no_write_to_binlog,
            target,
        })
    }
}

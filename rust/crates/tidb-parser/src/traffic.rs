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

//! Complete hand-parser translation of `pkg/parser/traffic_parser.go`.

use tidb_ast::{
    AdminStmt, RefreshStatsMode, RefreshStatsStmt, StatsObject, TrafficCaptureOption,
    TrafficReplayOption, TrafficStmt,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{is_ident_like_name, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn is_traffic_source_statement(&self) -> bool {
        self.is_kw(kw::TRAFFIC)
            || ((self.is_kw(kw::SHOW) || self.is_kw(kw::CANCEL)) && self.is_kw_at(1, kw::TRAFFIC))
            || (self.is_kw(kw::REFRESH) && self.is_kw_at(1, kw::STATS))
    }

    pub(crate) fn parse_traffic_source_statement(&mut self) -> PResult<AdminStmt> {
        if self.is_kw(kw::TRAFFIC) {
            Ok(AdminStmt::Traffic(Box::new(self.parse_traffic()?)))
        } else if self.is_kw(kw::SHOW) {
            self.advance();
            self.parse_traffic_jobs(TrafficStmt::ShowJobs)
        } else if self.is_kw(kw::CANCEL) {
            self.advance();
            self.parse_traffic_jobs(TrafficStmt::CancelJobs)
        } else {
            Ok(AdminStmt::RefreshStats(Box::new(
                self.parse_refresh_stats()?,
            )))
        }
    }

    fn parse_traffic(&mut self) -> PResult<TrafficStmt> {
        self.expect_kw(kw::TRAFFIC)?;
        if self.is_kw(kw::CAPTURE) {
            self.advance();
            self.expect_kw(kw::TO)?;
            let dir = self.parse_traffic_string("expected TRAFFIC CAPTURE path string")?;
            let mut options = Vec::new();
            while !self.at_eof() && !self.is_op(";") {
                let option = self.bump();
                if self.is_op("=") {
                    self.advance();
                }
                if option.text.eq_ignore_ascii_case("DURATION") {
                    let value = self.parse_traffic_string("expected DURATION string")?;
                    if value.as_bytes().last().is_some_and(u8::is_ascii_digit) {
                        return Err(self.err_here("invalid TRAFFIC CAPTURE duration"));
                    }
                    options.push(TrafficCaptureOption::Duration(value));
                } else if option.text.eq_ignore_ascii_case("ENCRYPTION_METHOD") {
                    options.push(TrafficCaptureOption::EncryptionMethod(
                        self.parse_traffic_string("expected ENCRYPTION_METHOD string")?,
                    ));
                } else if option.text.eq_ignore_ascii_case("COMPRESS") {
                    let value = self.bump();
                    if value.kind == TokenKind::Str
                        || (!value.text.eq_ignore_ascii_case("TRUE")
                            && !value.text.eq_ignore_ascii_case("FALSE"))
                    {
                        return Err(self.err_here("invalid boolean value for COMPRESS"));
                    }
                    options.push(TrafficCaptureOption::Compress(
                        value.text.eq_ignore_ascii_case("TRUE"),
                    ));
                } else {
                    return Err(self.err_here("unknown TRAFFIC CAPTURE option"));
                }
            }
            Ok(TrafficStmt::Capture { dir, options })
        } else if self.is_kw(kw::REPLAY) {
            self.advance();
            self.expect_kw(kw::FROM)?;
            let dir = self.parse_traffic_string("expected TRAFFIC REPLAY path string")?;
            let mut options = Vec::new();
            while !self.at_eof() && !self.is_op(";") {
                let option = self.bump();
                if self.is_op("=") {
                    self.advance();
                }
                if option.text.eq_ignore_ascii_case("USER") {
                    options.push(TrafficReplayOption::User(
                        self.parse_traffic_string("expected TRAFFIC REPLAY USER string")?,
                    ));
                } else if option.text.eq_ignore_ascii_case("PASSWORD") {
                    options.push(TrafficReplayOption::Password(
                        self.parse_traffic_string("expected TRAFFIC REPLAY PASSWORD string")?,
                    ));
                } else if option.text.eq_ignore_ascii_case("SPEED") {
                    let value = self.bump();
                    options.push(TrafficReplayOption::Speed(traffic_token_value(
                        self, &value,
                    )));
                } else if option.text.eq_ignore_ascii_case("READ_ONLY")
                    || option.text.eq_ignore_ascii_case("READONLY")
                {
                    let value = self.bump();
                    options.push(TrafficReplayOption::ReadOnly(
                        traffic_token_value(self, &value).eq_ignore_ascii_case("TRUE"),
                    ));
                } else {
                    return Err(self.err_here("unknown TRAFFIC REPLAY option"));
                }
            }
            Ok(TrafficStmt::Replay { dir, options })
        } else {
            Err(self.err_here("expected TRAFFIC CAPTURE or REPLAY"))
        }
    }

    fn parse_traffic_jobs(&mut self, statement: TrafficStmt) -> PResult<AdminStmt> {
        self.expect_kw(kw::TRAFFIC)?;
        self.expect_kw(kw::JOBS)?;
        Ok(AdminStmt::Traffic(Box::new(statement)))
    }

    fn parse_refresh_stats(&mut self) -> PResult<RefreshStatsStmt> {
        self.expect_kw(kw::REFRESH)?;
        self.expect_kw(kw::STATS)?;
        let objects = self.parse_stats_object_list()?;
        let mode = if self.is_kw(kw::FULL) {
            self.advance();
            Some(RefreshStatsMode::Full)
        } else if self.is_kw(kw::LITE) {
            self.advance();
            Some(RefreshStatsMode::Lite)
        } else {
            None
        };
        let cluster_wide = if self.is_kw(kw::CLUSTER) {
            self.advance();
            true
        } else {
            false
        };
        Ok(RefreshStatsStmt {
            objects,
            mode,
            cluster_wide,
        })
    }

    /// Parses Go's shared non-empty `StatsObjectList`. `FLUSH STATS_DELTA`
    /// can call this source-owned helper when that separate statement owner
    /// gains its typed payload.
    pub(crate) fn parse_stats_object_list(&mut self) -> PResult<Vec<StatsObject>> {
        let mut objects = Vec::new();
        loop {
            let object = if self.is_op("*") {
                self.advance();
                self.expect_op(".")?;
                self.expect_op("*")?;
                StatsObject::Global
            } else if is_ident_like_name(self.peek()) {
                let first = self.bump().text;
                if self.is_op(".") {
                    self.advance();
                    if self.is_op("*") {
                        self.advance();
                        StatsObject::Database(first.into_owned())
                    } else if is_ident_like_name(self.peek()) {
                        StatsObject::Table {
                            database: Some(first.into_owned()),
                            table: self.bump().text.into_owned(),
                        }
                    } else {
                        return Err(self.err_here("expected table name or '*'"));
                    }
                } else {
                    StatsObject::Table {
                        database: None,
                        table: first.into_owned(),
                    }
                }
            } else {
                return Err(self.err_here("expected statistics object"));
            };
            objects.push(object);
            if !self.is_op(",") {
                return Ok(objects);
            }
            self.advance();
        }
    }

    fn parse_traffic_string(&mut self, message: &str) -> PResult<String> {
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here(message));
        }
        Ok(self.bumped_string())
    }
}

fn traffic_token_value(parser: &Parser<'_>, token: &tidb_lexer::BorrowedToken<'_>) -> String {
    if token.kind == TokenKind::Str {
        parser.decode_string(&token.text)
    } else {
        token.text.as_ref().to_owned()
    }
}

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
use tidb_lexer::kw;

use crate::{PResult, Parser};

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
            let dir = self.parse_string_lit()?;
            let mut options = vec![self.parse_traffic_capture_option()?];
            while !self.at_statement_end() {
                options.push(self.parse_traffic_capture_option()?);
            }
            return Ok(TrafficStmt::Capture { dir, options });
        }
        self.expect_kw(kw::REPLAY)?;
        self.expect_kw(kw::FROM)?;
        let dir = self.parse_string_lit()?;
        let mut options = vec![self.parse_traffic_replay_option()?];
        while !self.at_statement_end() {
            options.push(self.parse_traffic_replay_option()?);
        }
        Ok(TrafficStmt::Replay { dir, options })
    }

    fn parse_traffic_capture_option(&mut self) -> PResult<TrafficCaptureOption> {
        let keyword = self.peek().keyword;
        if !matches!(keyword, kw::DURATION | kw::ENCRYPTION_METHOD | kw::COMPRESS) {
            return Err(self.err_here("expected a TRAFFIC CAPTURE option"));
        }
        self.advance();
        self.accept_eq();
        Ok(match keyword {
            kw::DURATION => {
                let value = self.parse_string_lit()?;
                self.check_go_duration("DURATION", &value)?;
                TrafficCaptureOption::Duration(value)
            }
            kw::ENCRYPTION_METHOD => TrafficCaptureOption::EncryptionMethod(self.parse_string_lit()?),
            _ => TrafficCaptureOption::Compress(self.parse_boolean()?),
        })
    }

    fn parse_traffic_replay_option(&mut self) -> PResult<TrafficReplayOption> {
        let keyword = self.peek().keyword;
        if !matches!(keyword, kw::USER | kw::PASSWORD | kw::SPEED | kw::READ_ONLY) {
            return Err(self.err_here("expected a TRAFFIC REPLAY option"));
        }
        self.advance();
        self.accept_eq();
        Ok(match keyword {
            kw::USER => TrafficReplayOption::User(self.parse_string_lit()?),
            kw::PASSWORD => TrafficReplayOption::Password(self.parse_string_lit()?),
            kw::SPEED => TrafficReplayOption::Speed(self.parse_num_text()?),
            _ => TrafficReplayOption::ReadOnly(self.parse_boolean()?),
        })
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
            } else {
                let first = self.parse_identifier()?;
                if self.is_op(".") {
                    self.advance();
                    if self.is_op("*") {
                        self.advance();
                        StatsObject::Database(first)
                    } else {
                        StatsObject::Table {
                            database: Some(first).filter(|name| !name.is_empty()),
                            table: self.parse_identifier()?,
                        }
                    }
                } else {
                    StatsObject::Table {
                        database: None,
                        table: first,
                    }
                }
            };
            objects.push(object);
            if !self.is_op(",") {
                return Ok(objects);
            }
            self.advance();
        }
    }
}

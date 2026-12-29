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

//! Remaining `misc.go` statement grammar.

use tidb_ast::{
    BinlogStmt, CalibrateResourceOption, CalibrateResourceStmt, CalibrateWorkload,
    CreateStatisticsStmt, ExtendedStatsType, KillStmt, KillTarget, RecommendIndexOption,
    RecommendIndexStmt, ServerControlStmt, SetConfigStmt, SetConfigTarget, TraceStmt,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_trace_stmt(&mut self) -> PResult<TraceStmt> {
        self.expect_kw(kw::TRACE)?;
        let mut format = "row".to_string();
        let mut trace_plan = false;
        let mut trace_plan_target = String::new();
        if self.is_kw(kw::PLAN) {
            self.advance();
            trace_plan = true;
            if self.is_kw(kw::TARGET) {
                self.advance();
                self.expect_op("=")?;
                trace_plan_target = self.parse_misc_string("TRACE PLAN target")?;
            }
        } else if self.is_kw(kw::FORMAT) {
            self.advance();
            self.expect_op("=")?;
            format = self.parse_misc_string("TRACE format")?;
        }
        if !self.starts_traceable() {
            // LOAD, SET and a variable's name are shifted before the error.
            let at = match self.peek().keyword {
                kw::LOAD => 1,
                kw::SET if self.is_kw_at(1, kw::DEFAULT) => 1,
                kw::SET => 2,
                _ => 0,
            };
            return Err(self.err_at(at, "unsupported TRACE inner statement"));
        }
        let statement_start = self.peek().offset;
        let mut statement = self.parse_statement()?;
        let statement_end = if self.at_eof() {
            self.source.len()
        } else {
            self.peek().offset
        };
        if statement_end > statement_start {
            let (encoding, text) = self.source_text(
                self.source[statement_start..statement_end]
                    .trim_end_matches([';', ' ', '\t', '\n']),
            );
            statement.set_text(encoding, text);
        }
        Ok(TraceStmt {
            format,
            trace_plan,
            trace_plan_target,
            statement: Box::new(statement),
        })
    }

    /// Whether the current tokens start a Go `TraceableStmt`.
    fn starts_traceable(&self) -> bool {
        self.is_op("(")
            || [
                kw::DELETE,
                kw::UPDATE,
                kw::INSERT,
                kw::REPLACE,
                kw::SELECT,
                kw::TABLE,
                kw::VALUES,
                kw::WITH,
                kw::BEGIN,
                kw::START,
                kw::COMMIT,
                kw::SAVEPOINT,
                kw::RELEASE,
                kw::ROLLBACK,
                kw::ANALYZE,
            ]
            .iter()
            .any(|&word| self.is_kw(word))
            || (self.is_kw(kw::LOAD) && self.is_kw_at(1, kw::DATA))
            || (self.is_kw(kw::SET)
                && (self.names_variable_at(1)
                    || !(self.is_kw_at(1, kw::ROLE)
                        || self.is_kw_at(1, kw::DEFAULT)
                        || self.is_kw_at(1, kw::BINDING))))
    }

    /// Go `BuiltinFunction`.
    pub(crate) fn parse_builtin_function(&mut self) -> PResult<tidb_ast::Expr> {
        if self.is_op("(") {
            self.advance();
            let call = self.parse_builtin_function()?;
            self.expect_op(")")?;
            return Ok(call);
        }
        let named = self.is_plain_name() || self.is_kw(kw::UUID) || self.is_kw(kw::REPLACE);
        if !named || !self.is_op_at(1, "(") {
            return Err(self.err_at(usize::from(named), "expected a function call"));
        }
        // Of the two keywords, UUID takes no argument and REPLACE needs some.
        let empty = self.is_op_at(2, ")");
        if self.is_kw(kw::UUID) && !empty || self.is_kw(kw::REPLACE) && empty {
            return Err(self.err_at(2, "wrong arguments of a function call"));
        }
        self.parse_named_func()
    }

    pub(crate) fn parse_binlog_stmt(&mut self) -> PResult<BinlogStmt> {
        self.expect_kw(kw::BINLOG)?;
        Ok(BinlogStmt {
            value: self.parse_misc_string("BINLOG payload")?,
        })
    }

    pub(crate) fn parse_kill_stmt(&mut self) -> PResult<KillStmt> {
        self.expect_kw(kw::KILL)?;
        let tidb_extension = if self.is_kw(kw::TIDB) {
            self.advance();
            true
        } else {
            false
        };
        let query = self.is_kw(kw::QUERY);
        let numbered = query || self.is_kw(kw::CONNECTION);
        if numbered {
            self.advance();
        }
        let target = if numbered || self.peek().kind == TokenKind::IntLit {
            KillTarget::ConnectionId(self.parse_length_num()?)
        } else {
            KillTarget::Expr(self.parse_builtin_function()?)
        };
        Ok(KillStmt {
            query,
            tidb_extension,
            target,
        })
    }

    pub(crate) fn parse_set_config(&mut self) -> PResult<SetConfigStmt> {
        self.expect_kw(kw::SET)?;
        self.expect_kw(kw::CONFIG)?;
        let target = if self.peek().kind == TokenKind::Str {
            SetConfigTarget::Instance(self.bumped_string())
        } else {
            SetConfigTarget::Component(self.parse_identifier()?.to_ascii_lowercase())
        };
        // Go `ConfigItemName`: identifiers joined by `.` and `-`.
        let mut name = self.parse_identifier()?;
        while self.is_op(".") || self.is_op("-") {
            name.push_str(&self.bump().text);
            name.push_str(&self.parse_identifier()?);
        }
        // Go `p.expectAny(eq, assignmentEq)`.
        if self.is_op(":=") {
            self.advance();
        } else {
            self.expect_op("=")?;
        }
        // Go `parseSetExpr`: yacc's `SetExpr`, so `DEFAULT`, `ON` and
        // `BINARY` are values.
        Ok(SetConfigStmt {
            target,
            name,
            value: self.parse_set_expr()?,
        })
    }

    /// Go `RecommendIndexStmt`.
    pub(crate) fn parse_recommend_stmt(&mut self) -> PResult<RecommendIndexStmt> {
        self.expect_kw(kw::RECOMMEND)?;
        self.expect_kw(kw::INDEX)?;
        let keyword = self.peek().keyword;
        if !matches!(
            keyword,
            kw::RETURN | kw::RUN | kw::SHOW | kw::APPLY | kw::IGNORE | kw::SET
        ) {
            return Err(self.err_here("expected a RECOMMEND INDEX action"));
        }
        self.advance();
        Ok(match keyword {
            kw::RETURN => {
                self.expect_kw(kw::RESULT)?;
                self.expect_kw(kw::FOR)?;
                let sql = self.parse_string_lit()?;
                RecommendIndexStmt::ReturnResult { sql, options: self.parse_recommend_options_opt()? }
            }
            kw::RUN => {
                let sql = if self.is_kw(kw::FOR) {
                    self.advance();
                    Some(self.parse_string_lit()?).filter(|sql| !sql.is_empty())
                } else {
                    None
                };
                RecommendIndexStmt::Run { sql, options: self.parse_recommend_options_opt()? }
            }
            kw::SHOW => {
                self.expect_kw(kw::OPTION)?;
                RecommendIndexStmt::ShowOption
            }
            // Go's `$4.(int64)` panics beyond the range.
            kw::APPLY => RecommendIndexStmt::Apply(self.parse_int64_num()?),
            kw::IGNORE => RecommendIndexStmt::Ignore(self.parse_int64_num()?),
            _ => RecommendIndexStmt::Set(self.parse_recommend_options()?),
        })
    }

    /// The kind of an extended statistics object.
    pub(crate) fn parse_extended_stats_type(&mut self) -> PResult<ExtendedStatsType> {
        let stats_type = match self.peek().keyword {
            kw::CARDINALITY => ExtendedStatsType::Cardinality,
            kw::DEPENDENCY => ExtendedStatsType::Dependency,
            kw::CORRELATION => ExtendedStatsType::Correlation,
            _ => return Err(self.err_here("expected CARDINALITY, DEPENDENCY or CORRELATION")),
        };
        self.advance();
        Ok(stats_type)
    }

    /// Go `'(' ColumnNameList ')'`.
    pub(crate) fn parse_parenthesized_column_names(&mut self) -> PResult<Vec<tidb_ast::NamePath>> {
        self.expect_op("(")?;
        let columns = self.parse_comma_list(Self::parse_column_name)?;
        self.expect_op(")")?;
        Ok(columns)
    }

    /// Go `acceptNoWriteToBinlog`.
    pub(crate) fn accept_no_write_to_binlog(&mut self) -> bool {
        let present = self.is_kw(kw::NO_WRITE_TO_BINLOG) || self.is_kw(kw::LOCAL);
        if present {
            self.advance();
        }
        present
    }

    pub(crate) fn parse_create_statistics_stmt(&mut self) -> PResult<CreateStatisticsStmt> {
        self.expect_kw(kw::CREATE)?;
        self.expect_kw(kw::STATISTICS)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_identifier()?;
        self.expect_op("(")?;
        let stats_type = self.parse_extended_stats_type()?;
        self.expect_op(")")?;
        self.expect_kw(kw::ON)?;
        let table = self.parse_table_name()?;
        let columns = self.parse_parenthesized_column_names()?;
        Ok(CreateStatisticsStmt {
            if_not_exists,
            name,
            stats_type,
            table,
            columns,
        })
    }

    pub(crate) fn parse_server_control(&mut self) -> PResult<ServerControlStmt> {
        if self.is_kw(kw::SHUTDOWN) {
            self.advance();
            Ok(ServerControlStmt::Shutdown)
        } else if self.is_kw(kw::RESTART) {
            self.advance();
            Ok(ServerControlStmt::Restart)
        } else {
            self.expect_kw(kw::HELP)?;
            Ok(ServerControlStmt::Help(
                self.parse_misc_string("HELP topic")?,
            ))
        }
    }

    pub(crate) fn parse_calibrate_resource_stmt(&mut self) -> PResult<CalibrateResourceStmt> {
        self.expect_kw(kw::CALIBRATE)?;
        self.expect_kw(kw::RESOURCE)?;
        if self.is_kw(kw::WORKLOAD) {
            self.advance();
            let workload = match self.peek().keyword {
                kw::TPCC => CalibrateWorkload::Tpcc,
                kw::OLTP_READ_WRITE => CalibrateWorkload::OltpReadWrite,
                kw::OLTP_READ_ONLY => CalibrateWorkload::OltpReadOnly,
                kw::OLTP_WRITE_ONLY => CalibrateWorkload::OltpWriteOnly,
                kw::TPCH_10 => CalibrateWorkload::Tpch10,
                _ => return Err(self.err_here("unknown CALIBRATE workload")),
            };
            self.advance();
            return Ok(CalibrateResourceStmt {
                workload: Some(workload),
                options: Vec::new(),
            });
        }
        let options = if self.at_statement_end() {
            Vec::new()
        } else {
            self.parse_unique_options(
                Self::parse_calibrate_option,
                same_calibrate_kind,
                "Dupliated options specified",
            )?
        };
        Ok(CalibrateResourceStmt {
            workload: None,
            options,
        })
    }

    /// Go `DynamicCalibrateResourceOption`.
    fn parse_calibrate_option(&mut self) -> PResult<CalibrateResourceOption> {
        let keyword = self.peek().keyword;
        if !matches!(keyword, kw::START_TIME | kw::END_TIME | kw::DURATION) {
            return Err(self.err_here("expected a CALIBRATE RESOURCE option"));
        }
        self.advance();
        self.accept_eq();
        Ok(match keyword {
            kw::START_TIME => CalibrateResourceOption::StartTime(self.parse_expression(prec::NONE)?),
            kw::END_TIME => CalibrateResourceOption::EndTime(self.parse_expression(prec::NONE)?),
            _ if self.is_kw(kw::INTERVAL) => {
                self.advance();
                let value = self.parse_expression(prec::NONE)?;
                let unit = self.parse_time_unit()?;
                CalibrateResourceOption::DurationInterval { value, unit }
            }
            _ => {
                let value = self.parse_string_lit()?;
                crate::duration::parse_config_duration(&value).map_err(|error| {
                    self.err_action(&format!("The DURATION option is not a valid duration: {error}"))
                })?;
                CalibrateResourceOption::DurationString(value)
            }
        })
    }

    /// Go `RecommendIndexOptionListOpt`.
    fn parse_recommend_options_opt(&mut self) -> PResult<Vec<RecommendIndexOption>> {
        if !self.is_kw(kw::WITH) {
            return Ok(Vec::new());
        }
        self.advance();
        self.parse_recommend_options()
    }

    fn parse_recommend_options(&mut self) -> PResult<Vec<RecommendIndexOption>> {
        let mut options = Vec::new();
        loop {
            let name = self.parse_identifier()?;
            self.expect_op("=")?;
            options.push(RecommendIndexOption { name, value: self.parse_literal()? });
            if !self.is_op(",") {
                return Ok(options);
            }
            self.advance();
        }
    }

    fn parse_misc_string(&mut self, expected: &str) -> PResult<String> {
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here(&format!("expected {expected}")));
        }
        Ok(self.bumped_string())
    }

}

/// Go keeps one option of each `Tp`.
fn same_calibrate_kind(left: &CalibrateResourceOption, right: &CalibrateResourceOption) -> bool {
    matches!(
        (left, right),
        (
            CalibrateResourceOption::StartTime(_),
            CalibrateResourceOption::StartTime(_)
        ) | (
            CalibrateResourceOption::EndTime(_),
            CalibrateResourceOption::EndTime(_)
        ) | (
            CalibrateResourceOption::DurationString(_)
                | CalibrateResourceOption::DurationInterval { .. },
            CalibrateResourceOption::DurationString(_)
                | CalibrateResourceOption::DurationInterval { .. }
        )
    )
}

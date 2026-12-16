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

//! Typed `ADMIN` grammar translated from `pkg/parser/admin_stmt_parser.go`.
//!
//! Standalone `ANALYZE` and `FLUSH` have different Go source owners and stay
//! outside this module.

use tidb_ast::{
    AdminBindingControlKind, AdminCheckHandleRange, AdminCheckStmt, AdminChecksumStmt,
    CleanupTableLockStmt, AdminRecoverIndexStmt, AdminReloadKind, AdminShowDdlJobQueriesStmt,
    AdminShowDdlJobsStmt, AdminShowNextRowIdStmt, AdminShowSlowMode, AdminShowSlowStmt,
    AdminShowSlowTopScope, AdminStmt, BdrRole,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{ParseError, PResult, Parser};

#[path = "admin/ddl_job_alter.rs"]
mod ddl_job_alter;
#[path = "admin/ddl_job_control.rs"]
mod ddl_job_control;
#[path = "admin/flush_plan_cache.rs"]
mod flush_plan_cache;

impl<'sql> Parser<'sql> {
    /// Routes the complete `AdminStmtType` family with the `ADMIN` leader.
    pub(crate) fn parse_admin_statement(&mut self) -> PResult<AdminStmt> {
        if let Some(scope) = flush_plan_cache::parse(self)? {
            return Ok(AdminStmt::FlushPlanCache(scope));
        }
        if let Some(control) = ddl_job_control::parse(self)? {
            return Ok(AdminStmt::DdlJobControl(Box::new(control)));
        }
        if let Some(alter) = ddl_job_alter::parse(self)? {
            return Ok(AdminStmt::AlterDdlJobs(Box::new(alter)));
        }
        if (self.is_kw_at(1, kw::SET) || self.is_kw_at(1, kw::UNSET)) && self.is_kw_at(2, kw::BDR) {
            return self.parse_admin_bdr_role();
        }
        if self.is_kw_at(1, kw::SHOW) && self.is_kw_at(2, kw::BDR) && self.is_kw_at(3, kw::ROLE) {
            self.advance();
            self.advance();
            self.advance();
            self.advance();
            return Ok(AdminStmt::ShowBdrRole);
        }
        if self.is_kw_at(1, kw::SHOW) && self.is_kw_at(2, kw::SLOW) {
            return Ok(AdminStmt::ShowSlow(Box::new(self.parse_admin_show_slow()?)));
        }
        if self.is_kw_at(1, kw::SHOW) && self.is_kw_at(2, kw::DDL) && self.is_kw_at(3, kw::JOBS) {
            return Ok(AdminStmt::ShowDdlJobs(Box::new(
                self.parse_admin_show_ddl_jobs()?,
            )));
        }
        if self.is_kw_at(1, kw::SHOW)
            && self.is_kw_at(2, kw::DDL)
            && self.is_kw_at(3, kw::JOB)
            && self.is_kw_at(4, kw::QUERIES)
        {
            return Ok(AdminStmt::ShowDdlJobQueries(Box::new(
                self.parse_admin_show_ddl_job_queries()?,
            )));
        }
        if self.is_kw_at(1, kw::SHOW) && self.is_kw_at(2, kw::DDL) {
            return self.parse_admin_show_ddl();
        }
        if self.is_admin_show_next_row_id() {
            return Ok(AdminStmt::ShowNextRowId(Box::new(
                self.parse_admin_show_next_row_id()?,
            )));
        }
        if self.is_kw_at(1, kw::RELOAD) {
            return Ok(AdminStmt::Reload(self.parse_admin_reload()?));
        }
        if self.is_kw_at(1, kw::CREATE) && self.is_kw_at(2, kw::WORKLOAD) {
            self.expect_kw(kw::ADMIN)?;
            self.expect_kw(kw::CREATE)?;
            self.expect_kw(kw::WORKLOAD)?;
            if self.is_kw(kw::SNAPSHOT) {
                self.advance();
            }
            return Ok(AdminStmt::CreateWorkloadSnapshot);
        }
        if self.is_kw_at(1, kw::PLUGINS) {
            return self.parse_admin_plugins();
        }
        if self.is_kw_at(1, kw::FLUSH) && self.is_kw_at(2, kw::BINDINGS) {
            self.advance();
            self.advance();
            self.advance();
            return Ok(AdminStmt::BindingControl(AdminBindingControlKind::Flush));
        }
        if self.is_kw_at(1, kw::CAPTURE) && self.is_kw_at(2, kw::BINDINGS) {
            self.advance();
            self.advance();
            self.advance();
            return Ok(AdminStmt::BindingControl(AdminBindingControlKind::Capture));
        }
        if self.is_kw_at(1, kw::EVOLVE) && self.is_kw_at(2, kw::BINDINGS) {
            self.advance();
            self.advance();
            self.advance();
            return Ok(AdminStmt::BindingControl(AdminBindingControlKind::Evolve));
        }
        if self.is_kw_at(1, kw::CHECKSUM) {
            return Ok(AdminStmt::AdminChecksum(Box::new(
                self.parse_admin_checksum()?,
            )));
        }
        if self.is_kw_at(1, kw::RECOVER) {
            return Ok(AdminStmt::AdminRecoverIndex(Box::new(
                self.parse_admin_recover_index()?,
            )));
        }
        if self.is_kw_at(1, kw::CLEANUP) && self.is_kw_at(2, kw::INDEX) {
            return Ok(AdminStmt::AdminCleanupIndex(Box::new(
                self.parse_admin_index_operation("CLEANUP")?,
            )));
        }
        if self.is_kw_at(1, kw::CHECK) {
            return Ok(AdminStmt::AdminCheck(Box::new(self.parse_admin_check()?)));
        }
        // go's yacc grammar: the ADMIN sub-productions consume their keywords
        // and fail AT the first unrecognized token (captured: ADMIN CLEANUP
        // ALL JOBS answers column 17 near "ALL JOBS"). The expect chains
        // reproduce those positions byte-for-byte.
        // Each two-word arm consumes ADMIN first: expect_kw checks the
        // CURRENT token, and the error must anchor at the token AFTER the
        // verb (oracle: ADMIN SHOW NEXT_ROW_ID errors at NEXT_ROW_ID,
        // column 22; ADMIN FLUSH STATS_META at STATS_META, column 22;
        // ADMIN SHOW ALL JOBS at ALL, column 14).
        if self.is_kw_at(1, kw::CLEANUP) {
            self.advance();
            self.expect_kw(kw::CLEANUP)?;
            self.expect_kw(kw::JOBS)?;
            return Err(self.err_here("expected a job id list"));
        }
        if self.is_kw_at(1, kw::FLUSH) {
            self.advance();
            self.expect_kw(kw::FLUSH)?;
            return Err(self.err_here("expected an ADMIN FLUSH target"));
        }
        if self.is_kw_at(1, kw::SHOW) {
            // Go `parseAdminShow`: a name target (`TELEMETRY`, or
            // `NEXT_ROW_ID` read as the table of `SHOW table NEXT_ROW_ID`)
            // parses as a table name, finds no `NEXT_ROW_ID` after it and
            // returns no statement, which `parseStatement` reports at the
            // statement's first token (column 5 near the whole text). A
            // keyword target (ALL of ALL JOBS) fails AT the keyword.
            let statement_start = self.peek().clone();
            self.advance();
            self.expect_kw(kw::SHOW)?;
            if self.is_kw(kw::NEXT_ROW_ID) || self.peek().kind != TokenKind::Keyword {
                return Err(ParseError {
                    message: "expected an ADMIN SHOW target".to_owned(),
                    offset: statement_start.end_offset,
                    near_offset: statement_start.offset,
                    terror: None,
                    message_follows_near: false,
                });
            }
            return Err(self.err_here("expected an ADMIN SHOW target"));
        }
        // go's yacc: the ADMIN production consumed ADMIN and fails AT the
        // verb token no sub-production matched (oracle: ADMIN UPDATE
        // STATS_META ... errors at UPDATE, column 12; ADMIN PLUG-IN ... at
        // PLUG, column 10 — the col is the verb token's end and near is the
        // rest of the input from its start). Consuming ADMIN puts the verb
        // under err_here's anchor.
        self.advance();
        Err(self.err_here("unsupported ADMIN command"))
    }

    fn parse_admin_plugins(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::PLUGINS)?;
        let enable = if self.is_kw(kw::ENABLE) {
            self.advance();
            true
        } else {
            // Go selects DISABLE for every non-ENABLE token and consumes
            // that token without validating it, including EOF.
            self.advance();
            false
        };
        let mut plugins = Vec::new();
        while !self.at_eof() && !self.is_op(";") {
            plugins.push(self.bumped_table_name());
            if self.is_op(",") {
                self.advance();
            } else {
                break;
            }
        }
        Ok(AdminStmt::Plugins { enable, plugins })
    }

    /// Parses Go's distinct `CleanupTableLockStmt` production. The table
    /// list is nonempty; restore uses Go's canonical comma spacing and quoted
    /// table-name paths.
    pub(crate) fn parse_admin_cleanup_table_lock(&mut self) -> PResult<CleanupTableLockStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::CLEANUP)?;
        self.expect_kw(kw::TABLE)?;
        self.expect_kw(kw::LOCK)?;
        let mut tables = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        Ok(CleanupTableLockStmt { tables })
    }

    /// Parses `ADMIN CHECK`: table lists, or one index with optional ranges.
    fn parse_admin_check(&mut self) -> PResult<AdminCheckStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::CHECK)?;
        if self.is_kw(kw::TABLE) {
            self.advance();
            let mut tables = vec![self.parse_table_name()?];
            while self.is_op(",") {
                self.advance();
                tables.push(self.parse_table_name()?);
            }
            return Ok(AdminCheckStmt::Table { tables });
        }
        if self.is_kw(kw::INDEX) {
            self.advance();
            let table = self.parse_table_name()?;
            // Go's `parseName` is deliberately narrower than table-name
            // parsing: an index name must be an identifier, not an arbitrary
            // non-reserved keyword.
            let index = self.parse_name_or_keyword()?;
            let mut handle_ranges = Vec::new();
            if self.is_op("(") {
                loop {
                    self.expect_op("(")?;
                    let begin = self.parse_admin_check_handle()?;
                    self.expect_op(",")?;
                    let end = self.parse_admin_check_handle()?;
                    self.expect_op(")")?;
                    handle_ranges.push(AdminCheckHandleRange { begin, end });
                    if self.is_op(",") {
                        self.advance();
                    } else {
                        break;
                    }
                }
            }
            return Ok(AdminCheckStmt::Index {
                table,
                index,
                handle_ranges,
            });
        }
        Err(self.err_here("expected TABLE or INDEX after ADMIN CHECK"))
    }

    /// Parses Go's distinct `ADMIN CHECKSUM TABLE table [, table ...]`
    /// production rather than folding it into `ADMIN CHECK TABLE`.
    fn parse_admin_checksum(&mut self) -> PResult<AdminChecksumStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::CHECKSUM)?;
        self.expect_kw(kw::TABLE)?;
        let mut tables = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        Ok(AdminChecksumStmt { tables })
    }

    /// Parses Go's `ADMIN RECOVER INDEX table index` production.
    fn parse_admin_recover_index(&mut self) -> PResult<AdminRecoverIndexStmt> {
        self.parse_admin_index_operation("RECOVER")
    }

    fn parse_admin_index_operation(&mut self, operation: &str) -> PResult<AdminRecoverIndexStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(operation)?;
        self.expect_kw(kw::INDEX)?;
        // go's `tableName` production takes the lexer's identifier (or
        // quoted-identifier) token only: a KEYWORD token in the table
        // position is a syntax error AT it (oracle: ADMIN CLEANUP INDEX
        // LOCK adm ib errors at LOCK, column 24, not after consuming it as
        // the table name).
        if self.peek().kind != TokenKind::Ident {
            return Err(self.err_here(""));
        }
        let table = self.parse_table_name()?;
        let index = self.parse_name_or_keyword()?;
        Ok(AdminRecoverIndexStmt { table, index })
    }

    /// Parses TiDB's BDR control commands. The unset state is a separate AST
    /// command, so an invalid empty BDR role cannot be constructed.
    fn parse_admin_bdr_role(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::ADMIN)?;
        let is_set = if self.is_kw(kw::SET) {
            self.advance();
            true
        } else {
            self.expect_kw(kw::UNSET)?;
            false
        };
        self.expect_kw(kw::BDR)?;
        // Go consumes the noun token without checking that it spells ROLE.
        self.advance();
        if !is_set {
            return Ok(AdminStmt::UnsetBdrRole);
        }
        if self.is_kw(kw::PRIMARY) {
            self.advance();
            Ok(AdminStmt::SetBdrRole(BdrRole::Primary))
        } else if self.is_kw(kw::SECONDARY) {
            self.advance();
            Ok(AdminStmt::SetBdrRole(BdrRole::Secondary))
        } else {
            Err(self.err_here("expected PRIMARY or SECONDARY after ADMIN SET BDR ROLE"))
        }
    }

    /// Direct translation of Go's value-less `ADMIN RELOAD` variants.
    fn parse_admin_reload(&mut self) -> PResult<AdminReloadKind> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::RELOAD)?;
        if self.is_kw(kw::STATISTICS) || self.is_kw(kw::STATS_EXTENDED) {
            self.advance();
            Ok(AdminReloadKind::Statistics)
        } else if self.is_kw(kw::OPT_RULE_BLACKLIST) {
            self.advance();
            Ok(AdminReloadKind::OptRuleBlacklist)
        } else if self.is_kw(kw::EXPR_PUSHDOWN_BLACKLIST) {
            self.advance();
            Ok(AdminReloadKind::ExprPushdownBlacklist)
        } else if self.is_kw(kw::BINDINGS) {
            self.advance();
            Ok(AdminReloadKind::Bindings)
        } else if self.is_kw(kw::CLUSTER) {
            self.advance();
            if self.is_kw(kw::BINDINGS) {
                self.advance();
            }
            Ok(AdminReloadKind::ClusterBindings)
        } else {
            Err(self.err_here("unsupported ADMIN RELOAD target"))
        }
    }

    /// Parses the unsigned integer tokens Go converts into signed handle
    /// endpoints and rejects values above `i64::MAX`.
    fn parse_admin_check_handle(&mut self) -> PResult<i64> {
        let token = self.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(self.err_here("expected an ADMIN CHECK INDEX integer handle"));
        }
        self.advance();
        let value: u64 = token.text.parse().map_err(|_| {
            self.err_here("ADMIN CHECK INDEX handle is out of range for signed 64-bit")
        })?;
        value.try_into().map_err(|_| {
            self.err_here("ADMIN CHECK INDEX handle is out of range for signed 64-bit")
        })
    }

    /// Parses `ADMIN SHOW SLOW {RECENT | TOP [INTERNAL | ALL]} count`.
    fn parse_admin_show_slow(&mut self) -> PResult<AdminShowSlowStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::SLOW)?;
        if self.at_eof() || self.is_op(";") {
            return Ok(AdminShowSlowStmt {
                mode: AdminShowSlowMode::Top(AdminShowSlowTopScope::Default),
                count: 0,
            });
        }
        let mode = if self.is_kw(kw::RECENT) {
            self.advance();
            AdminShowSlowMode::Recent
        } else if self.is_kw(kw::TOP) {
            self.advance();
            let scope = if self.is_kw(kw::INTERNAL) {
                self.advance();
                AdminShowSlowTopScope::Internal
            } else if self.is_kw(kw::ALL) {
                self.advance();
                AdminShowSlowTopScope::All
            } else {
                AdminShowSlowTopScope::Default
            };
            AdminShowSlowMode::Top(scope)
        } else {
            return Err(self.err_here("expected RECENT or TOP after ADMIN SHOW SLOW"));
        };
        let token = self.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(self.err_here("expected an integer count after ADMIN SHOW SLOW mode"));
        }
        self.advance();
        let count = token
            .text
            .parse()
            .map_err(|_| self.err_here("expected an integer count after ADMIN SHOW SLOW mode"))?;
        Ok(AdminShowSlowStmt { mode, count })
    }

    /// Parses only Go's `ADMIN SHOW DDL JOBS [number] [WHERE expression]`
    /// branch, excluding sibling `ADMIN SHOW DDL` and `JOB QUERIES` forms.
    fn parse_admin_show_ddl_jobs(&mut self) -> PResult<AdminShowDdlJobsStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::DDL)?;
        self.expect_kw(kw::JOBS)?;
        let job_number = if self.peek().kind == TokenKind::IntLit {
            let token = self.bump();
            token.text.parse().map_err(|_| {
                self.err_here("ADMIN SHOW DDL JOBS number is out of signed 64-bit range")
            })?
        } else {
            0
        };
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(self.parse_expr(crate::prec::NONE)?)
        } else {
            None
        };
        Ok(AdminShowDdlJobsStmt {
            job_number,
            where_clause,
        })
    }

    /// Parses only Go's `ADMIN SHOW DDL JOB QUERIES` list/range alternatives.
    /// Bare `ADMIN SHOW DDL` and `ADMIN SHOW DDL JOBS` keep their own leaves.
    fn parse_admin_show_ddl_job_queries(&mut self) -> PResult<AdminShowDdlJobQueriesStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::DDL)?;
        self.expect_kw(kw::JOB)?;
        self.expect_kw(kw::QUERIES)?;
        if self.is_kw(kw::LIMIT) {
            self.advance();
            let mut count = 0;
            let mut offset = 0;
            if self.peek().kind == TokenKind::IntLit {
                count =
                    self.bump().text.parse().map_err(|_| {
                        self.err_here("DDL job query LIMIT integer is out of range")
                    })?;
                if self.is_op(",") {
                    self.advance();
                    offset = count;
                    if self.peek().kind == TokenKind::IntLit {
                        count = self.bump().text.parse().map_err(|_| {
                            self.err_here("DDL job query LIMIT integer is out of range")
                        })?;
                    }
                } else if self.is_kw(kw::OFFSET) {
                    self.advance();
                    if self.peek().kind == TokenKind::IntLit {
                        offset = self.bump().text.parse().map_err(|_| {
                            self.err_here("DDL job query LIMIT integer is out of range")
                        })?;
                    }
                }
            }
            return Ok(AdminShowDdlJobQueriesStmt::Limit { offset, count });
        }

        let mut job_ids = Vec::new();
        loop {
            if self.peek().kind == TokenKind::IntLit {
                job_ids.push(
                    self.bump()
                        .text
                        .parse()
                        .map_err(|_| self.err_here("DDL job query ID is out of range"))?,
                );
            }
            if self.is_op(",") {
                self.advance();
            } else {
                break;
            }
        }
        Ok(AdminShowDdlJobQueriesStmt::JobIds(job_ids))
    }

    /// Parses Go's value-less `ADMIN SHOW DDL` leaf after its typed JOBS and
    /// JOB QUERIES extensions have already claimed their longer prefixes.
    fn parse_admin_show_ddl(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::DDL)?;
        Ok(AdminStmt::ShowDdl)
    }

    /// Detects only Go's `ADMIN SHOW table NEXT_ROW_ID` production.
    fn is_admin_show_next_row_id(&self) -> bool {
        if !(self.is_kw(kw::ADMIN) && self.is_kw_at(1, kw::SHOW)) {
            return false;
        }
        let mut offset = 2;
        if self.is_op_at(offset, "*") && self.is_op_at(offset + 1, ".") {
            offset += 3;
        } else {
            if !crate::is_table_name_first_token(self.peek_n(offset)) {
                return false;
            }
            offset += 1;
            if self.is_op_at(offset, ".") && !self.is_op_at(offset + 1, "*") {
                offset += 2;
            }
        }
        self.is_kw_at(offset, kw::NEXT_ROW_ID)
    }

    /// Parses the typed table payload selected by
    /// [`Self::is_admin_show_next_row_id`].
    fn parse_admin_show_next_row_id(&mut self) -> PResult<AdminShowNextRowIdStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        let table = self.parse_table_name()?;
        if !self.is_kw(kw::NEXT_ROW_ID) {
            // go consumed the whole input (NEXT_ROW_ID taken as the table
            // name) and failed AT EOF: column 22, near EMPTY.
            return Err(self.err_at_eof("expected NEXT_ROW_ID"));
        }
        self.expect_kw(kw::NEXT_ROW_ID)?;
        Ok(AdminShowNextRowIdStmt { table })
    }
}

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

use crate::{PResult, Parser};

#[path = "admin/ddl_job_alter.rs"]
mod ddl_job_alter;
#[path = "admin/ddl_job_control.rs"]
mod ddl_job_control;
#[path = "admin/flush_plan_cache.rs"]
mod flush_plan_cache;

impl<'sql> Parser<'sql> {
    /// Routes the complete `AdminStmtType` family with the `ADMIN` leader.
    pub(crate) fn parse_admin_stmt(&mut self) -> PResult<AdminStmt> {
        if let Some(scope) = flush_plan_cache::parse(self)? {
            return Ok(AdminStmt::FlushPlanCache(scope));
        }
        if let Some(control) = ddl_job_control::parse(self)? {
            return Ok(AdminStmt::DdlJobControl(Box::new(control)));
        }
        if let Some(alter) = ddl_job_alter::parse(self)? {
            return Ok(AdminStmt::AlterDdlJobs(Box::new(alter)));
        }
        if self.is_kw_at(1, kw::SHOW) && (self.is_kw_at(3, kw::NEXT_ROW_ID) || self.is_op_at(3, ".")) {
            return Ok(AdminStmt::ShowNextRowId(Box::new(
                self.parse_admin_show_next_row_id()?,
            )));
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
        if self.is_kw_at(1, kw::SHOW) && self.is_kw_at(2, kw::DDL) && !self.is_kw_at(3, kw::JOB) {
            return self.parse_admin_show_ddl();
        }
        if self.is_kw_at(1, kw::RELOAD) {
            return Ok(AdminStmt::Reload(self.parse_admin_reload()?));
        }
        if self.is_kw_at(1, kw::CREATE) && self.is_kw_at(2, kw::WORKLOAD) {
            self.expect_kw(kw::ADMIN)?;
            self.expect_kw(kw::CREATE)?;
            self.expect_kw(kw::WORKLOAD)?;
            self.expect_kw(kw::SNAPSHOT)?;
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
        if self.is_kw_at(1, kw::SHOW)
            && ![kw::BDR, kw::DDL].contains(&self.peek_n(2).keyword)
            && (crate::is_identifier(self.peek_n(2)) || self.is_op_at(2, "*"))
        {
            return Ok(AdminStmt::ShowNextRowId(Box::new(
                self.parse_admin_show_next_row_id()?,
            )));
        }
        Err(self.err_in_phrases(ADMIN_HEADS, "unsupported ADMIN command"))
    }

    fn parse_admin_plugins(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::PLUGINS)?;
        let enable = self.is_kw(kw::ENABLE);
        if enable {
            self.advance();
        } else {
            self.expect_kw(kw::DISABLE)?;
        }
        let plugins = self.parse_identifier_list()?;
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
            let index = self.parse_identifier()?;
            let mut handle_ranges = Vec::new();
            if self.is_op("(") {
                loop {
                    self.expect_op("(")?;
                    let begin = self.parse_int64_num()?;
                    self.expect_op(",")?;
                    let end = self.parse_int64_num()?;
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
        let table = self.parse_table_name()?;
        let index = self.parse_identifier()?;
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
        self.expect_kw(kw::ROLE)?;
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
            self.expect_kw(kw::BINDINGS)?;
            Ok(AdminReloadKind::ClusterBindings)
        } else {
            Err(self.err_here("unsupported ADMIN RELOAD target"))
        }
    }

    /// Parses `ADMIN SHOW SLOW {RECENT | TOP [INTERNAL | ALL]} count`.
    fn parse_admin_show_slow(&mut self) -> PResult<AdminShowSlowStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::SLOW)?;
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
        let count = self.parse_length_num()?;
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
            self.parse_int64_num()?
        } else {
            0
        };
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(self.parse_expression(crate::prec::NONE)?)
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
        if !self.is_kw(kw::LIMIT) {
            return Ok(AdminShowDdlJobQueriesStmt::JobIds(self.parse_num_list()?));
        }
        self.advance();
        let first = self.parse_length_num()?;
        let (offset, count) = if self.is_op(",") {
            self.advance();
            (first, self.parse_length_num()?)
        } else if self.is_kw(kw::OFFSET) {
            self.advance();
            (self.parse_length_num()?, first)
        } else {
            (0, first)
        };
        Ok(AdminShowDdlJobQueriesStmt::Limit { offset, count })
    }

    /// Go `NumList`.
    pub(crate) fn parse_num_list(&mut self) -> PResult<Vec<i64>> {
        let mut numbers = vec![self.parse_int64_num()?];
        while self.is_op(",") {
            self.advance();
            numbers.push(self.parse_int64_num()?);
        }
        Ok(numbers)
    }

    /// Parses Go's value-less `ADMIN SHOW DDL` leaf after its typed JOBS and
    /// JOB QUERIES extensions have already claimed their longer prefixes.
    fn parse_admin_show_ddl(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        self.expect_kw(kw::DDL)?;
        Ok(AdminStmt::ShowDdl)
    }

    /// Go's `ADMIN SHOW table NEXT_ROW_ID`.
    fn parse_admin_show_next_row_id(&mut self) -> PResult<AdminShowNextRowIdStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::SHOW)?;
        let table = self.parse_table_name()?;
        self.expect_kw(kw::NEXT_ROW_ID)?;
        Ok(AdminShowNextRowIdStmt { table })
    }
}

/// The leading words of the `ADMIN` commands, to find where a statement of
/// none of them goes wrong.
const ADMIN_HEADS: &[&[tidb_lexer::KeywordId]] = &[
    &[kw::ADMIN, kw::ALTER, kw::DDL, kw::JOBS],
    &[kw::ADMIN, kw::CANCEL, kw::DDL, kw::JOBS],
    &[kw::ADMIN, kw::CAPTURE, kw::BINDINGS],
    &[kw::ADMIN, kw::CLEANUP, kw::INDEX],
    &[kw::ADMIN, kw::CLEANUP, kw::TABLE, kw::LOCK],
    &[kw::ADMIN, kw::CREATE, kw::WORKLOAD],
    &[kw::ADMIN, kw::EVOLVE, kw::BINDINGS],
    &[kw::ADMIN, kw::FLUSH, kw::BINDINGS],
    &[kw::ADMIN, kw::FLUSH, kw::GLOBAL, kw::PLAN_CACHE],
    &[kw::ADMIN, kw::FLUSH, kw::INSTANCE, kw::PLAN_CACHE],
    &[kw::ADMIN, kw::FLUSH, kw::PLAN_CACHE],
    &[kw::ADMIN, kw::FLUSH, kw::SESSION, kw::PLAN_CACHE],
    &[kw::ADMIN, kw::PAUSE, kw::DDL, kw::JOBS],
    &[kw::ADMIN, kw::REPAIR, kw::TABLE],
    &[kw::ADMIN, kw::RESUME, kw::DDL, kw::JOBS],
    &[kw::ADMIN, kw::SET, kw::BDR],
    &[kw::ADMIN, kw::SHOW, kw::BDR, kw::ROLE],
    &[kw::ADMIN, kw::SHOW, kw::DDL, kw::JOB, kw::QUERIES],
    &[kw::ADMIN, kw::UNSET, kw::BDR],
];
